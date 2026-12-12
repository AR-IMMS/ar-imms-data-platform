from __future__ import annotations

import json
from pathlib import Path

from arimms_dp.align.runner import align_experiment
from arimms_dp.config import load_bundle
from arimms_dp.datasets.builder import build_dataset
from arimms_dp.enrich.runner import enrich_experiment
from arimms_dp.evaluation.runner import run_evaluation
from arimms_dp.features.engine import build_features
from arimms_dp.io.aligned_reader import AlignedReader
from arimms_dp.io.gt_reader import GroundTruthReader
from arimms_dp.io.store import LocalFSStore
from arimms_dp.labels.builder import build_labels
from arimms_dp.synth.generator import generate_synthetic_run

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_evaluation_reproducibility_slices_and_unverified_isolation(tmp_path: Path) -> None:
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

    # train_ratio=0.0 puts SCN-00 in train and ALL 4 completed fault experiments (including cascading SCN-01/02/04 and host SCN-05) in test!
    build_dataset(store, bundle, dataset_id="ds-eval", run_ids=["run-synth-01"], seed=42, train_ratio=0.25)

    j1_path, m1_path, rep1 = run_evaluation(store, bundle, dataset_id="ds-eval", eval_id="eval-01", seed=42)
    j1b_path, _, rep1b = run_evaluation(store, bundle, dataset_id="ds-eval", eval_id="eval-01", seed=42)
    j2_path, _, rep2 = run_evaluation(store, bundle, dataset_id="ds-eval", eval_id="eval-02", seed=42)

    # Re-running the same evaluation produces identical content_hash & identical report minus generated_at.
    assert rep1["content_hash"] == rep1b["content_hash"]
    assert {k: v for k, v in rep1.items() if k != "generated_at"} == {
        k: v for k, v in rep1b.items() if k != "generated_at"
    }
    assert j1_path == j1b_path

    # Even with a different eval_id, every metric, slice, and RCA result is bit-for-bit identical.
    r1_norm = {k: v for k, v in rep1.items() if k not in {"generated_at", "eval_id", "content_hash"}}
    r2_norm = {k: v for k, v in rep2.items() if k not in {"generated_at", "eval_id", "content_hash"}}
    assert json.dumps(r1_norm, sort_keys=True) == json.dumps(r2_norm, sort_keys=True)
    assert store.exists(j2_path)

    # Check primary & secondary AD windows + detectors
    assert set(rep1["ad"]["primary"].keys()) == {"robust_zscore", "isolation_forest"}
    assert set(rep1["ad"]["secondary"].keys()) == {"robust_zscore", "isolation_forest"}
    assert rep1["ad"]["primary"]["robust_zscore"]["point_adjusted"]["optimistic_warning"] is True

    # Check RCA rankers ran
    assert set(rep1["rca"]["robust_zscore"].keys()) == {"onset_magnitude", "topology_pagerank"}
    assert rep1["rca"]["robust_zscore"]["topology_pagerank"]["num_cases"] >= 1

    # Check effect_not_verified isolated reporting
    unv = rep1["unverified_experiments"]
    assert unv["num_experiments"] == 1
    assert unv["experiment_keys"] == ["run-synth-01/SCN-05/default/r1"]

    # Check Markdown report renders cleanly with required sections
    md_text = store.read_bytes(m1_path).decode("utf-8")
    assert "## Anomaly Detection — `primary` Label Window" in md_text
    assert "## Anomaly Detection — `secondary` Label Window" in md_text
    assert "## Root Cause Analysis (RCA)" in md_text
    assert "`effect_not_verified`" in md_text
    assert store.exists(j1_path)
