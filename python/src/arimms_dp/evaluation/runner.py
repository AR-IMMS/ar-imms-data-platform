from __future__ import annotations

import json
from typing import Any

import numpy as np

from arimms_dp.config import Bundle, parse_duration_ms
from arimms_dp.datasets.loader import DatasetSplitFrame, load_dataset_manifest, load_split_frame
from arimms_dp.detectors import create_detector
from arimms_dp.evaluation.ad_metrics import (
    compute_detection_delay_s,
    compute_event_metrics,
    compute_false_alarms_per_hour,
    compute_point_adjusted_f1,
    compute_point_metrics,
)
from arimms_dp.evaluation.rca_metrics import RCACase, compute_rca_metrics
from arimms_dp.evaluation.report import write_evaluation_reports
from arimms_dp.io.parquet_io import read_parquet_table
from arimms_dp.io.store import Store
from arimms_dp.rca import create_ranker


def _bootstrap_ci(values: list[float], seed: int, n_boot: int = 200) -> list[float] | None:
    if len(values) < 2:
        return None
    rng = np.random.default_rng(seed)
    arr = np.asarray(values, dtype=np.float64)
    means = [float(np.mean(rng.choice(arr, size=len(arr), replace=True))) for _ in range(n_boot)]
    return [float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))]


def _evaluate_ad_frame(
    frame: DatasetSplitFrame,
    scores: np.ndarray,
    preds: np.ndarray,
    step_ms: int,
    seed: int,
) -> dict[str, Any]:
    pt = compute_point_metrics(frame.y_anomaly, preds)
    fa_hr = compute_false_alarms_per_hour(frame.y_anomaly, preds, step_ms=step_ms)

    # Group per (experiment_key, entity_id) for event metrics and per experiment_key for detection delay
    by_exp_ent: dict[tuple[str, str], list[int]] = {}
    by_exp: dict[str, list[int]] = {}
    for idx, m in enumerate(frame.meta):
        by_exp_ent.setdefault((m["experiment_key"], m["entity_id"]), []).append(idx)
        by_exp.setdefault(m["experiment_key"], []).append(idx)

    series_pairs = [
        (frame.y_anomaly[idxs], preds[idxs])
        for _, idxs in sorted(by_exp_ent.items())
    ]
    ev = compute_event_metrics(series_pairs)
    pa = compute_point_adjusted_f1(series_pairs)

    delays: list[float] = []
    per_exp_f1: list[float] = []
    for ek, idxs in sorted(by_exp.items()):
        ts_arr = np.array([frame.meta[i]["ts_ms"] for i in idxs], dtype=np.int64)
        yt_exp = frame.y_anomaly[idxs]
        yp_exp = preds[idxs]
        # Experiment-level alarm at ts = max over entities at that ts
        unique_ts = np.unique(ts_arr)
        exp_yt = np.array([int(np.max(yt_exp[ts_arr == t])) for t in unique_ts], dtype=np.int8)
        exp_yp = np.array([int(np.max(yp_exp[ts_arr == t])) for t in unique_ts], dtype=np.int8)
        d = compute_detection_delay_s(unique_ts, exp_yt, exp_yp)
        if d is not None:
            delays.append(d)
        if np.any(yt_exp == 1):
            per_exp_f1.append(float(compute_point_metrics(yt_exp, yp_exp)["f1"]))

    mean_delay = float(np.mean(delays)) if delays else None
    return {
        "point": pt,
        "event": ev,
        "point_adjusted": pa,
        "mean_detection_delay_s": mean_delay,
        "detection_delays_s": delays,
        "false_alarms_per_hour": fa_hr,
        "f1_bootstrap_ci95": _bootstrap_ci(per_exp_f1, seed=seed),
        "alarm_rate": float(np.mean(preds)) if len(preds) > 0 else 0.0,
    }


def _slice_value(meta_row: dict[str, Any], slice_dim: str) -> str:
    if slice_dim == "cascading":
        return "cascading" if meta_row["is_cascading"] else "single_entity"
    if slice_dim == "host_scope":
        return "multi_host" if meta_row["is_multi_host"] else "single_host"
    val = str(meta_row.get(slice_dim) or "unknown")
    return val if val else "unknown"


def run_evaluation(
    store: Store,
    bundle: Bundle,
    dataset_id: str,
    eval_id: str,
    eval_suite_id: str = "default",
    seed: int = 42,
    git_sha: str = "",
    code_version: str = "0.1.0",
) -> tuple[str, str, dict[str, Any]]:
    """Run AD + RCA evaluation suite over an L4 dataset and write reproducible JSON + MD reports."""
    if eval_suite_id not in bundle.eval_suites:
        raise KeyError(f"unknown EvaluationSuite {eval_suite_id!r}")
    suite = bundle.eval_suites[eval_suite_id]
    suite_spec = suite["spec"]

    ds_manifest = load_dataset_manifest(store, dataset_id)
    step_ms = parse_duration_ms(ds_manifest["step"])

    train_frame = load_split_frame(store, dataset_id, splits=("train",), label_window="primary")
    healthy_mask = train_frame.y_anomaly == 0
    X_train_healthy = train_frame.X[healthy_mask]
    if X_train_healthy.shape[0] == 0:
        raise ValueError(f"dataset {dataset_id!r} has zero healthy rows in train split")

    test_pri = load_split_frame(store, dataset_id, splits=("test",), label_window="primary")
    test_sec = load_split_frame(store, dataset_id, splits=("test",), label_window="secondary")
    unv_pri = load_split_frame(store, dataset_id, splits=("eval_unverified",), label_window="primary")

    detectors = {}
    for det_name in suite_spec["detectors"]:
        det = create_detector(det_name)
        det.fit(X_train_healthy, train_frame.feature_cols, seed=seed)
        detectors[det_name] = det

    ad_results: dict[str, dict[str, Any]] = {"primary": {}, "secondary": {}}
    test_scores_by_det: dict[str, np.ndarray] = {}
    test_preds_by_det: dict[str, np.ndarray] = {}

    for det_name, det in detectors.items():
        if test_pri.X.shape[0] > 0:
            scores = det.score(test_pri.X)
            preds = det.predict(test_pri.X)
            test_scores_by_det[det_name] = scores
            test_preds_by_det[det_name] = preds
            ad_results["primary"][det_name] = _evaluate_ad_frame(test_pri, scores, preds, step_ms, seed)
            ad_results["secondary"][det_name] = _evaluate_ad_frame(test_sec, scores, preds, step_ms, seed)

    # Slice breakdowns over primary test frame
    slices_out: dict[str, dict[str, dict[str, Any]]] = {}
    slice_dims = [s for s in suite_spec.get("slices", []) if s != "effect_not_verified"]
    if test_pri.X.shape[0] > 0:
        for dim in slice_dims:
            dim_buckets: dict[str, list[int]] = {}
            for idx, m in enumerate(test_pri.meta):
                dim_buckets.setdefault(_slice_value(m, dim), []).append(idx)
            slices_out[dim] = {}
            for sval, idxs in sorted(dim_buckets.items()):
                sub_frame = DatasetSplitFrame(
                    X=test_pri.X[idxs],
                    feature_cols=test_pri.feature_cols,
                    y_anomaly=test_pri.y_anomaly[idxs],
                    y_root_cause=test_pri.y_root_cause[idxs],
                    y_affected=test_pri.y_affected[idxs],
                    meta=[test_pri.meta[i] for i in idxs],
                    experiments=test_pri.experiments,
                )
                slices_out[dim][sval] = {}
                for det_name in detectors:
                    sm = _evaluate_ad_frame(
                        sub_frame,
                        test_scores_by_det[det_name][idxs],
                        test_preds_by_det[det_name][idxs],
                        step_ms,
                        seed,
                    )
                    slices_out[dim][sval][det_name] = {
                        "point_f1": sm["point"]["f1"],
                        "event_f1": sm["event"]["event_f1"],
                        "mean_detection_delay_s": sm["mean_detection_delay_s"],
                        "support_rows": len(idxs),
                    }

    # RCA evaluation on test fault experiments
    k_values = [int(k) for k in suite_spec.get("k_values", [1, 3, 5])]
    rca_out: dict[str, dict[str, Any]] = {}
    if test_pri.X.shape[0] > 0:
        exp_meta_map = {e["experiment_key"]: e for e in test_pri.experiments if e["fault_type"] != "none"}
        for det_name in detectors:
            det_scores = test_scores_by_det[det_name]
            rca_out[det_name] = {}
            for r_name in suite_spec["rca_rankers"]:
                ranker = create_ranker(r_name)
                cases: list[RCACase] = []
                for ek, exp_rec in sorted(exp_meta_map.items()):
                    ent_series: dict[str, list[tuple[int, float]]] = {}
                    for i, m in enumerate(test_pri.meta):
                        if m["experiment_key"] == ek:
                            ent_series.setdefault(m["entity_id"], []).append((m["ts_ms"], float(det_scores[i])))
                    edges = read_parquet_table(store, exp_rec["topology_edges_path"]).to_pylist()
                    rca_tgt = read_parquet_table(store, exp_rec["rca_targets_path"]).to_pylist()[0]
                    onset_ms = int(exp_rec["injected_at_ms"] or 0)
                    ranked = ranker.rank(ent_series, edges, onset_ts_ms=onset_ms, window_ms=60_000)
                    cases.append(
                        RCACase(
                            experiment_key=ek,
                            ranked_entities=[e for e, _ in ranked],
                            root_cause=str(rca_tgt["root_cause_entity_id"]),
                            affected=set(json.loads(rca_tgt["affected_entity_ids_json"] or "[]")),
                        )
                    )
                rca_out[det_name][r_name] = compute_rca_metrics(cases, k_values=k_values)

    # Separate reporting for effect_not_verified experiments (never mixed into train or main test aggregate)
    unv_section: dict[str, Any] = {
        "num_experiments": len(unv_pri.experiments),
        "experiment_keys": sorted(e["experiment_key"] for e in unv_pri.experiments),
        "detectors": {},
    }
    if unv_pri.X.shape[0] > 0:
        for det_name, det in detectors.items():
            uscores = det.score(unv_pri.X)
            upreds = det.predict(unv_pri.X)
            unv_section["detectors"][det_name] = _evaluate_ad_frame(unv_pri, uscores, upreds, step_ms, seed)

    report_core: dict[str, Any] = {
        "schema_version": "1.0",
        "eval_id": eval_id,
        "provenance": {
            "dataset_id": dataset_id,
            "dataset_content_hash": ds_manifest["content_hash"],
            "feature_set_id": ds_manifest["feature_set_id"],
            "feature_set_hash": ds_manifest["feature_set_hash"],
            "label_set_id": ds_manifest["label_set_id"],
            "label_set_hash": ds_manifest["label_set_hash"],
            "eval_suite_id": eval_suite_id,
            "eval_suite_hash": bundle.hashes[f"EvaluationSuite/{eval_suite_id}"],
            "seed": seed,
            "git_sha": git_sha,
            "code_version": code_version,
        },
        "ad": ad_results,
        "slices": slices_out,
        "rca": rca_out,
        "unverified_experiments": unv_section,
    }
    return write_evaluation_reports(store, eval_id, report_core)
