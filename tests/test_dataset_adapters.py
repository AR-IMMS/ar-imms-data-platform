"""Offline tests for RCAEval, SMD, LogHub, and live Parquet dataset adapters."""

from __future__ import annotations

import json
from io import BytesIO
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from arimms_dp.pipeline import run_arimms_dp
from contracts.v1 import GoldenCaseGroundTruthV1
from eval.datasets.adapters import (
    load_live_r2_normal_snapshot,
    load_loghub_subset,
    load_rcaeval_subset,
    load_smd_subset,
    load_topology_enrichment,
)
from snapshot_builder.reader import SnapshotReader
from storage.store import LocalFSStore

_ALLOWED_EDGES = {"contains", "runs_on", "depends_on", "cooled_by"}


def _assert_snapshot_clean_and_runnable(store: LocalFSStore, manifest_uri: str, gt_uri: str):
    reader = SnapshotReader(store)
    snap = reader.load_manifest(manifest_uri)
    data = reader.load_data(snap)

    for node in snap.asset_graph.nodes:
        assert (node.asset_type or "").upper() != "PDU"
        assert "pdu" not in node.ref.lower()
    for edge in snap.asset_graph.edges:
        assert edge.kind in _ALLOWED_EDGES
        assert edge.kind != "powered_by"

    gt = GoldenCaseGroundTruthV1.model_validate(json.loads(store.read_bytes(gt_uri).decode("utf-8")))
    bundle = run_arimms_dp(
        snap,
        metrics_meso=data.metrics_meso,
        metrics_macro_baseline=data.metrics_macro_baseline,
        logs_micro=data.logs_micro,
        traces_micro=data.traces_micro,
        change_events_meso=data.change_events_meso,
    )
    return snap, gt, bundle


def test_topology_enrichment_excludes_pdu_and_powered_by():
    enrichment_path = Path(__file__).resolve().parents[1] / "configs" / "topology_enrichment.yaml"
    cfg = load_topology_enrichment(enrichment_path)
    assert set(cfg["allowed_edges"]) == _ALLOWED_EDGES
    raw = enrichment_path.read_text(encoding="utf-8").lower()
    assert "powered_by" not in raw or "excludes" in raw
    assert "pdu" not in raw or "excludes" in raw


def test_all_four_adapters_emit_valid_4edge_snapshots(tmp_path: Path):
    store = LocalFSStore(tmp_path)
    enrichment_path = Path(__file__).resolve().parents[1] / "configs" / "topology_enrichment.yaml"

    # Seed closed telemetry/v1 Parquet rows spanning real T-24h baseline + current meso window.
    base_ts = 1_766_300_000_000
    rows = [
        {"ts_ms": base_ts - 86_400_000 + i * 15_000, "node_id": "vps-sg-01", "metric_name": "cpu_usage", "value": 25.0 + (0.1 if i % 2 == 0 else -0.1)}
        for i in range(16)
    ] + [
        {"ts_ms": base_ts + i * 15_000, "node_id": "vps-sg-01", "metric_name": "cpu_usage", "value": 25.0 + (0.1 if i % 2 == 0 else -0.1)}
        for i in range(16)
    ]
    tbl = pa.Table.from_pylist(rows)
    buf = BytesIO()
    pq.write_table(tbl, buf, compression="zstd")
    store.write_atomic("telemetry/v1/2026-12-21/part-000.parquet", buf.getvalue())

    rcaeval_refs = load_rcaeval_subset(store, enrichment_path=enrichment_path)
    smd_refs = load_smd_subset(store, enrichment_path=enrichment_path)
    loghub_refs = load_loghub_subset(store, enrichment_path=enrichment_path)
    live_refs = load_live_r2_normal_snapshot(store, enrichment_path=enrichment_path)

    assert len(rcaeval_refs) == 3
    assert len(smd_refs) == 2
    assert len(loghub_refs) == 1
    assert len(live_refs) == 1

    # RCAEval cases detect anomalies and produce RCA hypotheses.
    for ref in rcaeval_refs:
        _, gt, bundle = _assert_snapshot_clean_and_runnable(store, ref.manifest_uri, ref.ground_truth_uri)
        assert not gt.is_normal_case
        assert len(bundle.findings) >= 1
        assert len(bundle.rca_hypotheses) >= 1

    # SMD has 1 anomaly + 1 healthy baseline (zero false alarms).
    _, gt_anom, b_anom = _assert_snapshot_clean_and_runnable(store, smd_refs[0].manifest_uri, smd_refs[0].ground_truth_uri)
    assert not gt_anom.is_normal_case
    assert len(b_anom.findings) >= 1

    _, gt_norm, b_norm = _assert_snapshot_clean_and_runnable(store, smd_refs[1].manifest_uri, smd_refs[1].ground_truth_uri)
    assert gt_norm.is_normal_case
    assert len(b_norm.findings) == 0

    # LogHub detects error burst via Drain3.
    _, gt_log, b_log = _assert_snapshot_clean_and_runnable(store, loghub_refs[0].manifest_uri, loghub_refs[0].ground_truth_uri)
    assert gt_log.fault_type == "log_error_burst"
    assert len(b_log.findings) >= 1

    # Live Parquet normal snapshot yields zero false alarms.
    _, gt_live, b_live = _assert_snapshot_clean_and_runnable(store, live_refs[0].manifest_uri, live_refs[0].ground_truth_uri)
    assert gt_live.is_normal_case
    assert len(b_live.findings) == 0


def test_live_r2_returns_empty_without_real_prior_day_baseline(tmp_path: Path):
    """Anti-tautology: 1h telemetry must return [] instead of self-shifting meso as baseline."""
    store = LocalFSStore(tmp_path)
    enrichment_path = Path(__file__).resolve().parents[1] / "configs" / "topology_enrichment.yaml"
    tbl = pa.Table.from_pylist(
        [
            {"ts_ms": 1_766_300_000_000 + i * 15_000, "node_id": "vps-sg-01", "metric_name": "cpu_usage", "value": 25.0}
            for i in range(16)
        ]
    )
    buf = BytesIO()
    pq.write_table(tbl, buf, compression="zstd")
    store.write_atomic("telemetry/v1/2026-12-21/part-000.parquet", buf.getvalue())

    assert load_live_r2_normal_snapshot(store, enrichment_path=enrichment_path) == []


def test_real_format_fixtures_rcaeval_parquet_smd_and_loghub_exception(tmp_path: Path):
    enrichment_path = Path(__file__).resolve().parents[1] / "configs" / "topology_enrichment.yaml"
    store = LocalFSStore(tmp_path / "store")

    # 1. RCAEval HF metrics.parquet + inject_time.txt fixture (zero network).
    case_dir = tmp_path / "rcaeval" / "re1ob_checkoutservice_cpu_1"
    case_dir.mkdir(parents=True)
    inj_s = 1_700_000_000
    (case_dir / "inject_time.txt").write_text(str(inj_s), encoding="utf-8")
    times = list(range(inj_s - 600, inj_s + 300, 15))
    co_cpu = [10.0 + (0.2 if i % 2 == 0 else -0.2) if t < inj_s else 85.0 for i, t in enumerate(times)]
    fe_lat = [5.0 + (0.1 if i % 2 == 0 else -0.1) if t < inj_s + 60 else 40.0 for i, t in enumerate(times)]
    pq.write_table(
        pa.table({"time": times, "checkoutservice_cpu": co_cpu, "frontend_latency": fe_lat}),
        case_dir / "metrics.parquet",
    )
    rca_refs = load_rcaeval_subset(store, root_dir=tmp_path / "rcaeval", enrichment_path=enrichment_path)
    assert len(rca_refs) == 1
    _, gt_rca, b_rca = _assert_snapshot_clean_and_runnable(store, rca_refs[0].manifest_uri, rca_refs[0].ground_truth_uri)
    assert gt_rca.root_cause_asset_ref == "workload:checkoutservice"
    assert len(b_rca.findings) >= 1
    assert any(h["root_asset_ref"] == "workload:checkoutservice" for h in b_rca.rca_hypotheses[:2])

    # 2. SMD multi-row fixture with normal start + labeled anomaly segment.
    smd_dir = tmp_path / "smd"
    for split in ("train", "test", "test_label"):
        (smd_dir / split).mkdir(parents=True)
    train_rows = [f"{0.17 if i % 5 != 0 else 0.40},{0.20 + (i % 3) * 0.01},{0.50}" for i in range(300)]
    test_rows = [f"{0.22 + (i % 4) * 0.02},{0.21},{0.50}" for i in range(250)]
    labels = ["0"] * 250
    for i in range(180, 210):
        test_rows[i] = "0.22,0.95,0.50"
        labels[i] = "1"
    (smd_dir / "train" / "machine-1-2.txt").write_text("\n".join(train_rows) + "\n", encoding="utf-8")
    (smd_dir / "test" / "machine-1-2.txt").write_text("\n".join(test_rows) + "\n", encoding="utf-8")
    (smd_dir / "test_label" / "machine-1-2.txt").write_text("\n".join(labels) + "\n", encoding="utf-8")
    smd_refs = load_smd_subset(store, root_dir=smd_dir, enrichment_path=enrichment_path)
    assert len(smd_refs) == 2
    _, gt_n, b_n = _assert_snapshot_clean_and_runnable(store, smd_refs[0].manifest_uri, smd_refs[0].ground_truth_uri)
    _, gt_a, b_a = _assert_snapshot_clean_and_runnable(store, smd_refs[1].manifest_uri, smd_refs[1].ground_truth_uri)
    assert gt_n.is_normal_case and len(b_n.findings) == 0
    assert (not gt_a.is_normal_case) and len(b_a.findings) >= 1

    # 3. LogHub WARN ... Got exception lines trigger Drain3 burst finding.
    log_path = tmp_path / "HDFS_sample.log"
    log_lines = [
        f"081109 2140{i:02d} 2561 WARN dfs.DataNode$DataXceiver: Got exception while serving blk_{i} to /10.0.0.1"
        for i in range(6)
    ]
    log_path.write_text("\n".join(log_lines) + "\n", encoding="utf-8")
    lh_refs = load_loghub_subset(store, log_file=log_path, enrichment_path=enrichment_path)
    _, _, b_lh = _assert_snapshot_clean_and_runnable(store, lh_refs[0].manifest_uri, lh_refs[0].ground_truth_uri)
    assert len(b_lh.findings) >= 1

    # 4. Sock Shop RE2 multimodal fixture (metrics.parquet + logs.parquet with chronic noisy service).
    ss_dir = tmp_path / "rcaeval_ss" / "re2ss_carts_cpu_1"
    ss_dir.mkdir(parents=True)
    (ss_dir / "inject_time.txt").write_text(str(inj_s), encoding="utf-8")
    carts_cpu = [12.0 + (0.2 if i % 2 == 0 else -0.2) if t < inj_s else 90.0 for i, t in enumerate(times)]
    pq.write_table(pa.table({"time": times, "carts_cpu": carts_cpu}), ss_dir / "metrics.parquet")
    noise_ts = [inj_s - 290 + i * 2 for i in range(290)]  # steady-state warnings before & after inject
    burst_ts = [inj_s + i * 5 for i in range(5)]
    pq.write_table(
        pa.table(
            {
                "timestamp": noise_ts + burst_ts,
                "container_name": ["queue-master"] * len(noise_ts) + ["carts"] * len(burst_ts),
                "message": [f"RetryExec I/O exception connection retry seq={i}" for i in range(len(noise_ts))]
                + [f"ERROR request timeout connecting to carts-db req={i}" for i in range(len(burst_ts))],
            }
        ),
        ss_dir / "logs.parquet",
    )
    ss_refs = load_rcaeval_subset(store, root_dir=tmp_path / "rcaeval_ss", enrichment_path=enrichment_path)
    assert len(ss_refs) == 1
    snap_ss, gt_ss, b_ss = _assert_snapshot_clean_and_runnable(store, ss_refs[0].manifest_uri, ss_refs[0].ground_truth_uri)
    assert gt_ss.root_cause_asset_ref == "workload:carts"
    assert snap_ss.asset_graph.graph_version == "rcaeval_sockshop-4edge-v1"
    assert "traces" in snap_ss.missing_sources and "logs" not in snap_ss.missing_sources
    assert {"metric", "log"} <= {f.signal_type for f in b_ss.findings}
    # Chronic noisy queue-master warnings must be suppressed; carts must remain Rank #1!
    assert all(f.asset_ref != "workload:queue-master" for f in b_ss.findings if f.signal_type == "log")
    assert b_ss.rca_hypotheses[0]["root_asset_ref"] == "workload:carts"

    # 5. Online Boutique RE2 full 3-modality fixture (metrics + logs + traces with self-time).
    ob_dir = tmp_path / "rcaeval_full" / "re2ob_checkoutservice_delay_1"
    ob_dir.mkdir(parents=True)
    (ob_dir / "inject_time.txt").write_text(str(inj_s), encoding="utf-8")
    pq.write_table(
        pa.table(
            {
                "time": times,
                "checkoutservice_cpu": [10.0 + (0.2 if i % 2 == 0 else -0.2) for i in range(len(times))],
                "frontend_latency": [15.0 + (0.2 if i % 2 == 0 else -0.2) for i in range(len(times))],
            }
        ),
        ob_dir / "metrics.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "timestamp": [inj_s + i * 5 for i in range(4)],
                "container_name": ["checkoutservice"] * 4,
                "message": [f"WARN slow RPC deadline exceeded seq={i}" for i in range(4)],
            }
        ),
        ob_dir / "logs.parquet",
    )
    tr_ids, tr_sids, tr_pids, tr_svcs, tr_ts, tr_durs, tr_codes = [], [], [], [], [], [], []
    for i in range(24):
        ts_ms = (inj_s - 240 + i * 20) * 1000
        callee_us = (10_000 if ts_ms < inj_s * 1000 else 320_000)
        parent_us = 10_000 + callee_us
        tid = f"t-{i:03d}"
        tr_ids.extend([tid, tid])
        tr_sids.extend([f"p-{i}", f"c-{i}"])
        tr_pids.extend(["", f"p-{i}"])
        tr_svcs.extend(["frontend", "checkoutservice"])
        tr_ts.extend([ts_ms, ts_ms + 1])
        tr_durs.extend([parent_us, callee_us])
        tr_codes.extend([0, 0])
    pq.write_table(
        pa.table(
            {
                "traceID": tr_ids,
                "spanID": tr_sids,
                "parentSpanID": tr_pids,
                "serviceName": tr_svcs,
                "startTimeMillis": tr_ts,
                "duration": tr_durs,
                "statusCode": tr_codes,
            }
        ),
        ob_dir / "traces.parquet",
    )
    full_refs = load_rcaeval_subset(store, root_dir=tmp_path / "rcaeval_full", enrichment_path=enrichment_path)
    assert len(full_refs) == 1
    snap_f, gt_f, b_f = _assert_snapshot_clean_and_runnable(store, full_refs[0].manifest_uri, full_refs[0].ground_truth_uri)
    assert snap_f.missing_sources == []
    assert gt_f.root_cause_asset_ref == "workload:checkoutservice"
    assert {"log", "trace"} <= {f.signal_type for f in b_f.findings}
    assert b_f.rca_hypotheses[0]["root_asset_ref"] == "workload:checkoutservice"
