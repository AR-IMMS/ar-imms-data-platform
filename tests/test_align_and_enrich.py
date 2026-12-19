from __future__ import annotations

import json
import random
from pathlib import Path

from arimms_dp.metrics.aligner import align_experiment
from storage.config_loader import load_bundle
from arimms_dp.logs.drain import build_drain_miner, mine_templates_invariant
from arimms_dp.logs.runner import enrich_experiment
from storage.aligned_reader import AlignedReader
from storage.layout import parse_experiment_id
from storage.store import LocalFSStore
from eval.golden.synth import generate_synthetic_run

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_time_alignment_obs_state_and_missing_vs_unsupported(tmp_path: Path) -> None:
    bundle = load_bundle(REPO_ROOT / "definitions", REPO_ROOT / "schemas" / "definitions")
    store = LocalFSStore(tmp_path)
    exps = generate_synthetic_run(store, bundle, run_id="run-synth-01", seed=42)

    for exp in exps:
        align_experiment(store, bundle, exp, step="15s")
        enrich_experiment(store, bundle, exp, step="15s")

    reader = AlignedReader(store, step="15s")

    # 1. Check SCN-01: injected 1-bucket scrape gap on win-ws01 host.cpu.utilization; ubuntu-vm thermal unsupported.
    scn01 = parse_experiment_id("run-synth-01/SCN-01/container-throttle/r0")
    m_rows = reader.read_metrics(scn01).to_pylist()
    s_rows = reader.read_span_red(scn01).to_pylist()
    a_rows = reader.read_availability(scn01).to_pylist()
    l_rows = reader.read_log_counts(scn01).to_pylist()

    m_ts = {r["ts_ms"] for r in m_rows}
    s_ts = {r["ts_ms"] for r in s_rows}
    assert m_ts == s_ts
    assert all(ts % 15_000 == 0 for ts in m_ts)
    assert all(r["ts_ms"] in m_ts for r in l_rows)

    ubuntu_thermal = [
        r for r in a_rows
        if r["entity_id"] == "host:ubuntu-vm" and r["metric_id"] == "host.thermal.max_temp_c"
    ]
    assert len(ubuntu_thermal) == 1
    assert ubuntu_thermal[0]["supported"] is False
    assert ubuntu_thermal[0]["unsupported_buckets"] == ubuntu_thermal[0]["total_buckets"]
    assert ubuntu_thermal[0]["gap_buckets"] == 0

    win_thermal = [
        r for r in a_rows
        if r["entity_id"] == "host:win-ws01" and r["metric_id"] == "host.thermal.max_temp_c"
    ]
    assert win_thermal[0]["supported"] is True
    assert win_thermal[0]["observed_buckets"] == win_thermal[0]["total_buckets"]

    win_cpu_avail = [
        r for r in a_rows
        if r["entity_id"] == "host:win-ws01" and r["metric_id"] == "host.cpu.utilization"
    ][0]
    assert win_cpu_avail["gap_buckets"] == 1
    assert win_cpu_avail["observed_buckets"] == win_cpu_avail["total_buckets"] - 1

    # Verify availability partition sums for every row.
    for r in a_rows:
        tot = (
            r["observed_buckets"]
            + r["filled_buckets"]
            + r["gap_buckets"]
            + r["unsupported_buckets"]
            + r["not_applicable_buckets"]
        )
        assert tot == r["total_buckets"]

    # 2. Check SCN-02: OOMKill restart creates 2 gap buckets followed by observed recovery.
    scn02 = parse_experiment_id("run-synth-01/SCN-02/default/r0")
    scn02_m = reader.read_metrics(scn02).to_pylist()
    worker_cpu = sorted(
        [
            r for r in scn02_m
            if r["entity_id"] == "container:ubuntu-vm:edge-worker"
            and r["metric_id"] == "container.cpu.utilization"
        ],
        key=lambda x: x["ts_ms"],
    )
    states = [r["obs_state"] for r in worker_cpu]
    assert states.count("gap") == 2
    gap_indices = [i for i, st in enumerate(states) if st == "gap"]
    assert gap_indices == [9, 10]
    assert states[11] == "observed"


def test_drain3_template_ids_are_order_invariant_hashes() -> None:
    logs_a = [
        json.dumps({"level": "info", "msg": "processed job 1001 in 22 ms from 10.0.0.10"}),
        json.dumps({"level": "info", "msg": "processed job 1018 in 29 ms from 10.0.0.11"}),
        json.dumps({"level": "error", "msg": "upstream timeout after 250 ms calling 172.18.0.5:8080 job 1001"}),
        json.dumps({"level": "error", "msg": "upstream timeout after 310 ms calling 172.18.0.9:8080 job 1099"}),
        json.dumps({"level": "warn", "msg": "retrying trace a1b2c3d4-1111-2222-3333-444455556666 on worker-01"}),
    ]
    logs_b = list(reversed(logs_a))
    rng = random.Random(99)
    logs_c = list(logs_a)
    rng.shuffle(logs_c)

    res_a = mine_templates_invariant(logs_a)
    res_b = mine_templates_invariant(logs_b)
    res_c = mine_templates_invariant(logs_c)

    map_a = {raw: t.template_id for raw, t in zip(logs_a, res_a)}
    map_b = {raw: t.template_id for raw, t in zip(logs_b, res_b)}
    map_c = {raw: t.template_id for raw, t in zip(logs_c, res_c)}

    assert map_a == map_b == map_c
    # Same semantic template shares identical 12-hex SHA-256 ID.
    assert map_a[logs_a[0]] == map_a[logs_a[1]]
    assert map_a[logs_a[2]] == map_a[logs_a[3]]
    assert map_a[logs_a[0]] != map_a[logs_a[2]]
    for tid in map_a.values():
        assert len(tid) == 12
        int(tid, 16)  # valid lowercase hex


def test_drain3_masks_url_host_against_toxiproxy_leakage() -> None:
    logs = [
        json.dumps({"level": "error", "msg": 'worker call failed: Post "http://toxiproxy:18081/work": read tcp 172.18.0.4:1234->172.18.0.3:18081: read: connection reset by peer'}),
        json.dumps({"level": "error", "msg": 'worker call failed: Post "http://edge-worker:8081/work": read tcp 172.18.0.4:5678->172.18.0.2:8081: read: connection reset by peer'}),
    ]
    mined = mine_templates_invariant(logs)
    assert len(mined) == 2
    assert mined[0].template_id == mined[1].template_id
    assert "toxiproxy" not in mined[0].pattern.lower()
    assert "<URL_HOST>" in mined[0].pattern


def test_drain3_ini_loads_and_matches_default_miner() -> None:
    ini_path = REPO_ROOT / "definitions" / "logs" / "drain3.ini"
    assert ini_path.is_file()
    miner = build_drain_miner(ini_path=ini_path)
    masked = miner.masker.mask("upstream timeout after 250 ms calling http://edge-worker:8081")
    assert "<NUM>" in masked
    assert "<URL_HOST>" in masked
