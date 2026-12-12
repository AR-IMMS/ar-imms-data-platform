from __future__ import annotations

from pathlib import Path

from arimms_dp.align.runner import align_experiment
from arimms_dp.config import load_bundle
from arimms_dp.datasets.builder import build_dataset
from arimms_dp.datasets.loader import load_split_frame, load_splits_table
from arimms_dp.enrich.runner import enrich_experiment
from arimms_dp.features.engine import build_features
from arimms_dp.io.aligned_reader import AlignedReader
from arimms_dp.io.gt_reader import GroundTruthReader
from arimms_dp.io.store import LocalFSStore
from arimms_dp.labels.builder import build_labels
from arimms_dp.synth.generator import generate_synthetic_run

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_grouped_splits_isolation_and_join_loader(tmp_path: Path) -> None:
    bundle = load_bundle(REPO_ROOT / "definitions", REPO_ROOT / "schemas" / "definitions")
    store = LocalFSStore(tmp_path)
    exps = generate_synthetic_run(store, bundle, run_id="run-synth-01", seed=42)

    ar = AlignedReader(store, step="15s")
    gr = GroundTruthReader(store)
    for exp in exps:
        align_experiment(store, bundle, exp, step="15s")
        enrich_experiment(store, bundle, exp, step="15s")
        build_features(store, ar, bundle, exp, feature_set_id="base")
        build_labels(store, gr, bundle, exp, label_set_id="fault-window", step="15s")

    m1 = build_dataset(store, bundle, dataset_id="ds-test-01", run_ids=["run-synth-01"], seed=42)
    m2 = build_dataset(store, bundle, dataset_id="ds-test-01", run_ids=["run-synth-01"], seed=42)
    assert m1["content_hash"] == m2["content_hash"]
    assert m1["excluded_experiments"] == 1  # SCN-05/aborted/r0

    splits = load_splits_table(store, "ds-test-01")
    by_split: dict[str, set[str]] = {}
    for row in splits:
        by_split.setdefault(row["split"], set()).add(row["experiment_key"])

    # 1. Zero experiment overlap across any split.
    assert by_split.get("train", set()).isdisjoint(by_split.get("test", set()))
    assert by_split.get("train", set()).isdisjoint(by_split.get("eval_unverified", set()))
    assert by_split.get("test", set()).isdisjoint(by_split.get("eval_unverified", set()))

    # 2. effect_not_verified is strictly isolated in eval_unverified.
    assert by_split["eval_unverified"] == {"run-synth-01/SCN-05/default/r1"}
    assert "run-synth-01/SCN-05/aborted/r0" not in {r["experiment_key"] for r in splits}

    # 3. Join loader drops all join/label/GT columns from X and supports both windows.
    tr = load_split_frame(store, "ds-test-01", splits=("train",), label_window="primary")
    te_pri = load_split_frame(store, "ds-test-01", splits=("test",), label_window="primary")
    te_sec = load_split_frame(store, "ds-test-01", splits=("test",), label_window="secondary")

    assert tr.X.shape[0] > 0 and te_pri.X.shape[0] > 0
    assert te_pri.X.shape == te_sec.X.shape
    assert set(te_pri.feature_cols).isdisjoint({"ts_ms", "experiment_key", "entity_id", "y_anomaly", "scenario_id", "fault_type"})
    assert int(te_pri.y_anomaly.sum()) > 0
    assert int(te_sec.y_anomaly.sum()) != int(te_pri.y_anomaly.sum())
