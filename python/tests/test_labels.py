from __future__ import annotations

from pathlib import Path

from arimms_dp.config import load_bundle
from arimms_dp.io.gt_reader import GroundTruthReader
from arimms_dp.io.layout import labels_dir, parse_experiment_id
from arimms_dp.io.manifest import is_committed
from arimms_dp.io.parquet_io import read_parquet_table
from arimms_dp.io.store import LocalFSStore
from arimms_dp.labels.builder import build_labels
from arimms_dp.synth.generator import generate_synthetic_run

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_dual_label_windows_and_status_gate(tmp_path: Path) -> None:
    bundle = load_bundle(REPO_ROOT / "definitions", REPO_ROOT / "schemas" / "definitions")
    store = LocalFSStore(tmp_path)
    exps = generate_synthetic_run(store, bundle, run_id="run-synth-01", seed=42)
    gt_reader = GroundTruthReader(store)

    for exp in exps:
        build_labels(store, gt_reader, bundle, exp, label_set_id="fault-window", step="15s")

    s8 = bundle.short8["LabelSet/fault-window"]

    # 1. SCN-01 (completed, cascading): primary window != secondary window (+15s onset, +60s tail).
    scn01 = parse_experiment_id("run-synth-01/SCN-01/container-throttle/r0")
    d01 = labels_dir("fault-window", s8, scn01)
    exp01 = read_parquet_table(store, f"{d01}/experiments.parquet").to_pylist()[0]
    assert exp01["split_eligibility"] == "train_eval"
    assert exp01["is_cascading"] is True
    assert exp01["is_multi_host"] is False
    assert exp01["onset_delay_ms"] == 15_000

    p1 = read_parquet_table(store, f"{d01}/points_primary.parquet").to_pylist()
    p2 = read_parquet_table(store, f"{d01}/points_secondary.parquet").to_pylist()

    # Check on a single entity (edge-worker): primary starts at injected_at (6 buckets), secondary starts +15s and has +60s tail (9 buckets).
    p1_worker = [r for r in p1 if r["entity_id"] == "container:ubuntu-vm:edge-worker"]
    p2_worker = [r for r in p2 if r["entity_id"] == "container:ubuntu-vm:edge-worker"]
    assert sum(r["y_anomaly"] for r in p1_worker) == 6
    assert sum(r["y_anomaly"] for r in p2_worker) == 9
    assert all(r["y_entity_root_cause"] == r["y_anomaly"] for r in p1_worker)
    assert all(r["y_entity_affected"] == 0 for r in p1_worker)

    p1_gw = [r for r in p1 if r["entity_id"] == "container:ubuntu-vm:edge-gateway"]
    assert all(r["y_entity_affected"] == r["y_anomaly"] for r in p1_gw)

    # 2. SCN-05 repeat 1 (effect_not_verified): excluded from train (eval_only_unverified), secondary window all 0.
    unv = parse_experiment_id("run-synth-01/SCN-05/default/r1")
    d_unv = labels_dir("fault-window", s8, unv)
    exp_unv = read_parquet_table(store, f"{d_unv}/experiments.parquet").to_pylist()[0]
    assert exp_unv["split_eligibility"] == "eval_only_unverified"
    p2_unv = read_parquet_table(store, f"{d_unv}/points_secondary.parquet").to_pylist()
    assert sum(r["y_anomaly"] for r in p2_unv) == 0

    # 3. SCN-05 aborted: skipped completely (manifest exists with empty outputs).
    ab = parse_experiment_id("run-synth-01/SCN-05/aborted/r0")
    d_ab = labels_dir("fault-window", s8, ab)
    m_ab, ok_ab = is_committed(store, d_ab)
    assert ok_ab and m_ab is not None
    assert m_ab.outputs == []
    assert m_ab.row_counts["excluded_experiments"] == 1
