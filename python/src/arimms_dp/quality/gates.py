from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from arimms_dp.config import Bundle, parse_duration_ms
from arimms_dp.features.engine import assert_column_hygiene
from arimms_dp.io.aligned_reader import AlignedReader
from arimms_dp.io.gt_reader import GroundTruthReader
from arimms_dp.io.layout import ExperimentKey, features_dir, labels_dir, parse_experiment_id, quality_report_path
from arimms_dp.io.manifest import is_committed
from arimms_dp.io.parquet_io import read_parquet_table
from arimms_dp.io.store import Store

_CHAOS_FINGERPRINTS = ("toxiproxy", "chaos-runner", "/chaos/", "edge-loadgen")


def discover_run_experiments(store: Store, run_id: str) -> list[ExperimentKey]:
    exps: set[ExperimentKey] = set()
    prefix = "normalized/table=metrics"
    for f in store.list_files(prefix):
        if f.endswith("_MANIFEST.json") and f"run_id={run_id}/" in f:
            parts = f.split("/")
            try:
                r = next(p.split("=", 1)[1] for p in parts if p.startswith("run_id="))
                s = next(p.split("=", 1)[1] for p in parts if p.startswith("scenario="))
                v = next(p.split("=", 1)[1] for p in parts if p.startswith("variant="))
                rep = int(next(p.split("=", 1)[1] for p in parts if p.startswith("repeat=")))
                exps.add(ExperimentKey(run_id=r, scenario=s, variant=v, repeat=rep))
            except StopIteration:
                continue
    return sorted(exps, key=lambda e: str(e))


def run_quality_gates(
    store: Store,
    bundle: Bundle,
    run_id: str,
    step: str = "15s",
    feature_set_id: str = "base",
    label_set_id: str = "fault-window",
) -> dict[str, Any]:
    """Run all Phase 2 data integrity & anti-leakage checks and persist quality.json."""
    step_ms = parse_duration_ms(step)
    exps = discover_run_experiments(store, run_id)
    if not exps:
        raise ValueError(f"no experiments found for run_id={run_id!r}")

    aligned = AlignedReader(store, step=step)
    gt_reader = GroundTruthReader(store)

    fs_short8 = bundle.short8[f"FeatureSet/{feature_set_id}"]
    ls_short8 = bundle.short8[f"LabelSet/{label_set_id}"]
    ls_spec = bundle.labels[label_set_id]["spec"]
    exclude_statuses = set(ls_spec.get("exclude_status") or [])
    report_only_statuses = set(ls_spec.get("report_only_status") or [])

    checks: dict[str, dict[str, Any]] = {
        "time_alignment": {"passed": True, "details": []},
        "missing_vs_unsupported": {"passed": True, "details": []},
        "column_hygiene": {"passed": True, "details": []},
        "denylist_clean": {"passed": True, "details": []},
        "label_status_gate": {"passed": True, "details": []},
        "dual_label_windows": {"passed": True, "details": []},
    }

    for exp in exps:
        exp_str = str(exp)
        m_tbl = aligned.read_metrics(exp)
        s_tbl = aligned.read_span_red(exp)
        a_tbl = aligned.read_availability(exp)
        l_tbl = aligned.read_log_counts(exp)
        te_tbl = aligned.read_topology_entities(exp)

        # 1. Time alignment parity across signals
        m_ts = {int(x) for x in m_tbl.column("ts_ms").to_pylist()}
        s_ts = {int(x) for x in s_tbl.column("ts_ms").to_pylist()}
        l_ts = {int(x) for x in l_tbl.column("ts_ms").to_pylist()}
        if not m_ts or m_ts != s_ts or not l_ts.issubset(m_ts) or any(t % step_ms != 0 for t in m_ts):
            checks["time_alignment"]["passed"] = False
            checks["time_alignment"]["details"].append(f"{exp_str}: misaligned timestamps")

        # 2. Missing vs unsupported check (Linux VMs without thermal-capable tag must have 0 thermal gap)
        ent_tags: dict[str, set[str]] = {}
        for eid, tags_json in zip(te_tbl.column("entity_id").to_pylist(), te_tbl.column("tags_json").to_pylist()):
            try:
                ent_tags[str(eid)] = set(json.loads(tags_json or "[]"))
            except Exception:
                ent_tags[str(eid)] = set()

        for row in a_tbl.to_pylist():
            tot = (
                row["observed_buckets"]
                + row["filled_buckets"]
                + row["gap_buckets"]
                + row["unsupported_buckets"]
                + row["not_applicable_buckets"]
            )
            if tot != row["total_buckets"]:
                checks["missing_vs_unsupported"]["passed"] = False
                checks["missing_vs_unsupported"]["details"].append(
                    f"{exp_str} {row['entity_id']} {row['metric_id']}: bucket sum {tot} != {row['total_buckets']}"
                )
            if row["metric_id"].startswith("host.thermal.") and "thermal-capable" not in ent_tags.get(row["entity_id"], set()):
                if row["supported"] or row["gap_buckets"] != 0:
                    checks["missing_vs_unsupported"]["passed"] = False
                    checks["missing_vs_unsupported"]["details"].append(
                        f"{exp_str} {row['entity_id']}: non-thermal host reported gap/supported on thermal"
                    )

        # 3. Feature column hygiene
        f_dir = features_dir(feature_set_id, fs_short8, exp)
        f_tbl = read_parquet_table(store, f"{f_dir}/features.parquet")
        try:
            assert_column_hygiene(f_tbl.column_names)
        except ValueError as exc:
            checks["column_hygiene"]["passed"] = False
            checks["column_hygiene"]["details"].append(f"{exp_str}: {exc}")

        # 4. Denylist clean in L2/L3a
        for eid in te_tbl.column("entity_id").to_pylist():
            low = str(eid).lower()
            if any(fp in low for fp in _CHAOS_FINGERPRINTS):
                checks["denylist_clean"]["passed"] = False
                checks["denylist_clean"]["details"].append(f"{exp_str}: leaked entity {eid}")
        for pat in l_tbl.column("template_pattern").to_pylist():
            low = str(pat).lower()
            if any(fp in low for fp in _CHAOS_FINGERPRINTS):
                checks["denylist_clean"]["passed"] = False
                checks["denylist_clean"]["details"].append(f"{exp_str}: leaked log pattern {pat}")

        # 5 & 6. Label status gate + dual windows
        gt_row = gt_reader.read_ground_truth(exp).to_pylist()[0]
        status = str(gt_row["status"])
        l_dir = labels_dir(label_set_id, ls_short8, exp)
        m_lbl, ok_lbl = is_committed(store, l_dir)
        if not ok_lbl or m_lbl is None:
            checks["label_status_gate"]["passed"] = False
            checks["label_status_gate"]["details"].append(f"{exp_str}: missing labels manifest")
            continue

        if status in exclude_statuses:
            if m_lbl.outputs:
                checks["label_status_gate"]["passed"] = False
                checks["label_status_gate"]["details"].append(f"{exp_str}: excluded status {status} wrote label files")
        else:
            exp_meta = read_parquet_table(store, f"{l_dir}/experiments.parquet").to_pylist()[0]
            expected_elig = "eval_only_unverified" if status in report_only_statuses else "train_eval"
            if exp_meta["split_eligibility"] != expected_elig:
                checks["label_status_gate"]["passed"] = False
                checks["label_status_gate"]["details"].append(
                    f"{exp_str}: expected {expected_elig}, got {exp_meta['split_eligibility']}"
                )
            if not (store.exists(f"{l_dir}/points_primary.parquet") and store.exists(f"{l_dir}/points_secondary.parquet")):
                checks["dual_label_windows"]["passed"] = False
                checks["dual_label_windows"]["details"].append(f"{exp_str}: missing primary or secondary labels")

    overall = all(c["passed"] for c in checks.values())
    report = {
        "schema_version": "1.0",
        "run_id": run_id,
        "step": step,
        "feature_set_id": feature_set_id,
        "label_set_id": label_set_id,
        "experiments_checked": len(exps),
        "passed": overall,
        "checks": checks,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    out_path = quality_report_path(run_id)
    store.write_atomic(out_path, (json.dumps(report, indent=2) + "\n").encode("utf-8"))
    return report
