from __future__ import annotations

import hashlib
import math
import subprocess
from pathlib import Path

import pyarrow as pa

from arimms_dp.align.runner import align_experiment
from arimms_dp.config import load_bundle
from arimms_dp.enrich.runner import enrich_experiment
from arimms_dp.features.engine import build_features
from arimms_dp.io.aligned_reader import AlignedReader
from arimms_dp.io.gt_reader import GroundTruthReader
from arimms_dp.io.layout import features_dir, normalized_dir, parse_experiment_id, quality_report_path
from arimms_dp.io.parquet_io import read_parquet_table, write_parquet_atomic
from arimms_dp.io.store import LocalFSStore
from arimms_dp.labels.builder import build_labels
from arimms_dp.quality.gates import run_quality_gates
from arimms_dp.synth.generator import generate_synthetic_run

REPO_ROOT = Path(__file__).resolve().parents[2]


def _run_full_p2(store: LocalFSStore, bundle, exps) -> None:
    ar = AlignedReader(store, step="15s")
    gr = GroundTruthReader(store)
    for exp in exps:
        align_experiment(store, bundle, exp, step="15s")
        enrich_experiment(store, bundle, exp, step="15s")
        build_features(store, ar, bundle, exp, feature_set_id="base")
        build_labels(store, gr, bundle, exp, label_set_id="fault-window", step="15s")


def _row_values_equal(a: object, b: object) -> bool:
    if isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b):
        return True
    return a == b


def test_idempotent_rerun_and_quality_gates(tmp_path: Path) -> None:
    bundle = load_bundle(REPO_ROOT / "definitions", REPO_ROOT / "schemas" / "definitions")
    s1 = LocalFSStore(tmp_path / "r1")
    s2 = LocalFSStore(tmp_path / "r2")

    exps1 = generate_synthetic_run(s1, bundle, run_id="run-synth-01", seed=42)
    exps2 = generate_synthetic_run(s2, bundle, run_id="run-synth-01", seed=42)
    _run_full_p2(s1, bundle, exps1)
    _run_full_p2(s2, bundle, exps2)

    for layer in ("aligned", "features", "labels"):
        f1 = [f for f in s1.list_files(layer) if f.endswith(".parquet")]
        f2 = [f for f in s2.list_files(layer) if f.endswith(".parquet")]
        assert f1 == f2 and len(f1) > 0
        for rel in f1:
            h1 = hashlib.sha256(s1.read_bytes(rel)).hexdigest()
            h2 = hashlib.sha256(s2.read_bytes(rel)).hexdigest()
            assert h1 == h2, f"non-deterministic {rel}"

    rep = run_quality_gates(s1, bundle, "run-synth-01")
    assert rep["passed"] is True
    assert s1.exists(quality_report_path("run-synth-01"))


def test_label_perturbation_invariance(tmp_path: Path) -> None:
    """Deleting or corrupting ground_truth.parquet must produce bit-for-bit identical L3a features."""
    bundle = load_bundle(REPO_ROOT / "definitions", REPO_ROOT / "schemas" / "definitions")
    s_orig = LocalFSStore(tmp_path / "orig")
    s_pert = LocalFSStore(tmp_path / "pert")

    exps = generate_synthetic_run(s_orig, bundle, run_id="run-synth-01", seed=42)
    generate_synthetic_run(s_pert, bundle, run_id="run-synth-01", seed=42)

    # Delete ALL ground-truth / fault_windows / gt_entities files from s_pert!
    for tbl in ("ground_truth", "fault_windows", "gt_entities"):
        for f in s_pert.list_files(f"normalized/table={tbl}"):
            s_pert.delete(f)

    ar_orig = AlignedReader(s_orig, step="15s")
    ar_pert = AlignedReader(s_pert, step="15s")
    fs_s8 = bundle.short8["FeatureSet/base"]

    for exp in exps:
        align_experiment(s_orig, bundle, exp, step="15s")
        enrich_experiment(s_orig, bundle, exp, step="15s")
        build_features(s_orig, ar_orig, bundle, exp, feature_set_id="base")

        align_experiment(s_pert, bundle, exp, step="15s")
        enrich_experiment(s_pert, bundle, exp, step="15s")
        build_features(s_pert, ar_pert, bundle, exp, feature_set_id="base")

        rel = f"{features_dir('base', fs_s8, exp)}/features.parquet"
        h_orig = hashlib.sha256(s_orig.read_bytes(rel)).hexdigest()
        h_pert = hashlib.sha256(s_pert.read_bytes(rel)).hexdigest()
        assert h_orig == h_pert


def test_truncation_causality(tmp_path: Path) -> None:
    """Truncating all telemetry after t_cut must leave every feature value at ts_ms <= t_cut bit-identical."""
    bundle = load_bundle(REPO_ROOT / "definitions", REPO_ROOT / "schemas" / "definitions")
    s_full = LocalFSStore(tmp_path / "full")
    s_trunc = LocalFSStore(tmp_path / "trunc")

    generate_synthetic_run(s_full, bundle, run_id="run-synth-01", seed=42)
    generate_synthetic_run(s_trunc, bundle, run_id="run-synth-01", seed=42)

    exp = parse_experiment_id("run-synth-01/SCN-04/default/r0")

    # Determine midpoint timestamp from full L1 metrics, then delete all L1 rows > t_cut in s_trunc.
    m_rel = [f for f in s_trunc.list_files(normalized_dir("metrics", exp)) if f.endswith(".parquet")][0]
    m_tbl = read_parquet_table(s_trunc, m_rel)
    ts_all = sorted({int(x) for x in m_tbl.column("ts_ms").to_pylist()})
    t_cut = ts_all[len(ts_all) // 2]
    cutoff_ms = t_cut + 15_000 - 1  # keep all sub-bucket events belonging to bucket t_cut

    def _truncate_table(table: str, ts_col: str) -> None:
        for rel in s_trunc.list_files(normalized_dir(table, exp)):
            if not rel.endswith(".parquet"):
                continue
            tbl = read_parquet_table(s_trunc, rel)
            filtered = [r for r in tbl.to_pylist() if int(r[ts_col]) <= cutoff_ms]
            write_parquet_atomic(s_trunc, rel, pa.Table.from_pylist(filtered, schema=tbl.schema))

    _truncate_table("metrics", "ts_ms")
    _truncate_table("logs", "ts_ms")
    _truncate_table("spans", "start_ts_ms")

    # Run with identical explicit window [ts_all[0], ts_all[-1]]? No: align without window bounds
    # derives [min_ts, t_cut] for s_trunc and [min_ts, ts_all[-1]] for s_full — proving both grid
    # prefix and causal feature transforms are strictly independent of future samples!
    ar_full = AlignedReader(s_full, step="15s")
    ar_trunc = AlignedReader(s_trunc, step="15s")
    align_experiment(s_full, bundle, exp, step="15s")
    enrich_experiment(s_full, bundle, exp, step="15s")
    build_features(s_full, ar_full, bundle, exp, feature_set_id="base")

    align_experiment(s_trunc, bundle, exp, step="15s")
    enrich_experiment(s_trunc, bundle, exp, step="15s")
    build_features(s_trunc, ar_trunc, bundle, exp, feature_set_id="base")

    fs_s8 = bundle.short8["FeatureSet/base"]
    f_rel = f"{features_dir('base', fs_s8, exp)}/features.parquet"
    rows_full = {
        (r["ts_ms"], r["entity_id"]): r
        for r in read_parquet_table(s_full, f_rel).to_pylist()
        if r["ts_ms"] <= t_cut
    }
    rows_trunc = {
        (r["ts_ms"], r["entity_id"]): r
        for r in read_parquet_table(s_trunc, f_rel).to_pylist()
    }
    assert set(rows_full.keys()) == set(rows_trunc.keys())
    for k in rows_full:
        rf, rt = rows_full[k], rows_trunc[k]
        assert rf.keys() == rt.keys()
        for col in rf:
            assert _row_values_equal(rf[col], rt[col]), f"future leakage at {k} col={col}: {rf[col]} != {rt[col]}"


def test_end_to_end_from_go_fixture_to_python_quality_gate(tmp_path: Path) -> None:
    """Run Go dp run-local on run-fixture-01, then Python align->enrich->features->labels->quality."""
    subprocess.run(
        [
            "go",
            "run",
            "./cmd/dp",
            "run-local",
            "--definitions",
            str(REPO_ROOT / "definitions"),
            "--schemas",
            str(REPO_ROOT / "schemas" / "definitions"),
            "--fixture",
            str(REPO_ROOT / "testdata" / "fixtures" / "run-fixture-01"),
            "--data-root",
            str(tmp_path),
        ],
        cwd=REPO_ROOT / "go",
        check=True,
    )

    bundle = load_bundle(REPO_ROOT / "definitions", REPO_ROOT / "schemas" / "definitions")
    store = LocalFSStore(tmp_path)
    ar = AlignedReader(store, step="15s")
    gr = GroundTruthReader(store)

    exps = [
        parse_experiment_id("run-fixture-01/SCN-00/default/r0"),
        parse_experiment_id("run-fixture-01/SCN-01/container-throttle/r0"),
        parse_experiment_id("run-fixture-01/SCN-02/default/r0"),
        parse_experiment_id("run-fixture-01/SCN-05/default/r0"),
    ]
    for exp in exps:
        align_experiment(store, bundle, exp, step="15s")
        enrich_experiment(store, bundle, exp, step="15s")
        build_features(store, ar, bundle, exp, feature_set_id="base")
        build_labels(store, gr, bundle, exp, label_set_id="fault-window", step="15s")

    rep = run_quality_gates(store, bundle, "run-fixture-01")
    assert rep["passed"] is True, rep
