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
    enrichment_path = Path(__file__).resolve().parents[1] / "definitions" / "topology_enrichment.yaml"
    cfg = load_topology_enrichment(enrichment_path)
    assert set(cfg["allowed_edges"]) == _ALLOWED_EDGES
    raw = enrichment_path.read_text(encoding="utf-8").lower()
    assert "powered_by" not in raw or "excludes" in raw
    assert "pdu" not in raw or "excludes" in raw


def test_all_four_adapters_emit_valid_4edge_snapshots(tmp_path: Path):
    store = LocalFSStore(tmp_path)
    enrichment_path = Path(__file__).resolve().parents[1] / "definitions" / "topology_enrichment.yaml"

    # Seed a tiny closed telemetry/v1 Parquet file to exercise live_r2 adapter.
    tbl = pa.Table.from_pylist(
        [
            {"ts_ms": 1_766_300_000_000 + i * 15_000, "node_id": "vps-sg-01", "metric_name": "cpu_usage", "value": 25.0 + (0.1 if i % 2 == 0 else -0.1)}
            for i in range(16)
        ]
    )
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
