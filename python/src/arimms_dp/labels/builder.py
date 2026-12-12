from __future__ import annotations

import hashlib
import json
from typing import Any

import pyarrow as pa

from arimms_dp.config import Bundle, parse_duration_ms
from arimms_dp.io.gt_reader import GroundTruthReader
from arimms_dp.io.layout import ExperimentKey, labels_dir, normalized_dir
from arimms_dp.io.manifest import Manifest, is_committed, write_manifest
from arimms_dp.io.parquet_io import write_parquet_atomic
from arimms_dp.io.store import ArtifactRef, Store
from arimms_dp.runtime.envelope import compute_task_id

SCHEMA_VERSION = "1.0"

_POINTS_SCHEMA = pa.schema([
    ("ts_ms", pa.int64()),
    ("run_id", pa.string()),
    ("experiment_key", pa.string()),
    ("entity_id", pa.string()),
    ("y_anomaly", pa.int8()),
    ("y_entity_root_cause", pa.int8()),
    ("y_entity_affected", pa.int8()),
    ("split_eligibility", pa.string()),
    ("schema_version", pa.string()),
])

_EXPERIMENTS_SCHEMA = pa.schema([
    ("run_id", pa.string()),
    ("experiment_key", pa.string()),
    ("scenario_id", pa.string()),
    ("variant", pa.string()),
    ("repeat_index", pa.int32()),
    ("fault_type", pa.string()),
    ("status", pa.string()),
    ("split_eligibility", pa.string()),
    ("is_cascading", pa.bool_()),
    ("is_multi_host", pa.bool_()),
    ("onset_delay_ms", pa.int64()),
    ("injected_at_ms", pa.int64()),
    ("effect_verified_at_ms", pa.int64()),
    ("reverted_at_ms", pa.int64()),
    ("schema_version", pa.string()),
])

_RCA_TARGETS_SCHEMA = pa.schema([
    ("run_id", pa.string()),
    ("experiment_key", pa.string()),
    ("root_cause_entity_id", pa.string()),
    ("affected_entity_ids_json", pa.string()),
    ("split_eligibility", pa.string()),
    ("schema_version", pa.string()),
])


def _snap_label_grid(start_ms: int, end_ms: int, step_ms: int) -> list[int]:
    start_b = (int(start_ms) // step_ms) * step_ms
    end_b = (int(end_ms) // step_ms) * step_ms
    if end_b < start_b:
        end_b = start_b
    return list(range(start_b, end_b + 1, step_ms))


def _resolve_bound(gt_row: dict[str, Any], field_name: str, tail_ms: int = 0) -> int:
    val = int(gt_row.get(f"{field_name}_ms") or 0)
    if val <= 0:
        return 0
    return val + tail_ms


def build_labels(
    store: Store,
    gt_reader: GroundTruthReader,
    bundle: Bundle,
    exp: ExperimentKey,
    label_set_id: str = "fault-window",
    step: str = "15s",
    pad_before_ms: int = 15_000,
    pad_after_ms: int = 30_000,
    code_version: str = "0.1.0",
    task_id: str = "",
) -> str:
    """Build L3b primary + secondary label tables strictly from GroundTruthReader."""
    if label_set_id not in bundle.labels:
        raise KeyError(f"unknown LabelSet {label_set_id!r}")
    ls_def = bundle.labels[label_set_id]
    ls_spec = ls_def["spec"]
    ls_key = f"LabelSet/{label_set_id}"
    short8 = bundle.short8[ls_key]
    out_dir = labels_dir(label_set_id, short8, exp)
    step_ms = parse_duration_ms(step)

    input_refs: list[ArtifactRef] = []
    for table in ("ground_truth", "topology_entities"):
        for f in store.list_files(normalized_dir(table, exp)):
            if f.endswith(".parquet"):
                b = store.read_bytes(f)
                input_refs.append(ArtifactRef(f, hashlib.sha256(b).hexdigest(), len(b)))

    def_hashes = {"bundle": bundle.bundle_hash, ls_key: bundle.hashes[ls_key]}
    if not task_id:
        task_id = compute_task_id(
            "labels", "", input_refs, def_hashes, code_version,
            {"exp_key": str(exp), "label_set_id": label_set_id, "step": step},
        )
    _, ok = is_committed(store, out_dir, expected_task_id=task_id)
    if ok:
        return out_dir

    gt_table = gt_reader.read_ground_truth(exp)
    gt_rows = gt_table.to_pylist()
    if len(gt_rows) != 1:
        raise ValueError(f"expected 1 ground_truth row for {exp}, got {len(gt_rows)}")
    gt = gt_rows[0]

    status = str(gt["status"])
    include_set = set(ls_spec["include_status"])
    report_only_set = set(ls_spec.get("report_only_status") or [])
    exclude_set = set(ls_spec.get("exclude_status") or [])

    if status in include_set:
        eligibility = "train_eval"
    elif status in report_only_set:
        eligibility = "eval_only_unverified"
    elif status in exclude_set or True:
        write_manifest(
            store,
            out_dir,
            Manifest(
                task_id=task_id,
                stage="labels",
                run_id=exp.run_id,
                experiment_key=str(exp),
                inputs=input_refs,
                definition_hashes=def_hashes,
                code_version=code_version,
                row_counts={"excluded_experiments": 1},
                outputs=[],
            ),
        )
        return out_dir

    topo_ent = gt_reader.read_topology_entities(exp)
    entity_ids = sorted({str(e) for e in topo_ent.column("entity_id").to_pylist()})
    root_cause = str(gt.get("root_cause_entity_id") or "")
    affected = list(json.loads(gt.get("affected_entity_ids_json") or "[]"))
    affected_set = set(affected)
    target_hosts = list(json.loads(gt.get("target_hosts_json") or "[]"))
    if root_cause and root_cause not in entity_ids:
        entity_ids.append(root_cause)
        entity_ids.sort()

    b_start = int(gt.get("baseline_start_ms") or gt.get("requested_at_ms") or 0)
    r_end = int(gt.get("recovery_end_ms") or gt.get("reverted_at_ms") or b_start)
    grid = _snap_label_grid(b_start - pad_before_ms, r_end + pad_after_ms, step_ms)

    # Primary window: injected_at -> reverted_at
    pri_cfg = ls_spec["anomaly_window"]
    pri_tail = parse_duration_ms(pri_cfg["tail"]) if pri_cfg.get("tail") else 0
    pri_start = _resolve_bound(gt, pri_cfg["start"])
    pri_end = _resolve_bound(gt, pri_cfg["end"], tail_ms=pri_tail)

    # Secondary window: first variant (effect_verified_at -> reverted_at + tail)
    variants = list(ls_spec.get("variants") or [])
    if variants:
        sec_cfg = variants[0]
        sec_tail = parse_duration_ms(sec_cfg["tail"]) if sec_cfg.get("tail") else 0
        sec_start = _resolve_bound(gt, sec_cfg["start"])
        sec_end = _resolve_bound(gt, sec_cfg["end"], tail_ms=sec_tail)
    else:
        sec_start, sec_end = 0, 0

    def _build_points(w_start: int, w_end: int) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for ts_ms in grid:
            is_anom = 1 if (w_start > 0 and w_end > w_start and w_start <= ts_ms < w_end) else 0
            for eid in entity_ids:
                out.append({
                    "ts_ms": ts_ms,
                    "run_id": exp.run_id,
                    "experiment_key": str(exp),
                    "entity_id": eid,
                    "y_anomaly": is_anom,
                    "y_entity_root_cause": 1 if (is_anom and eid == root_cause) else 0,
                    "y_entity_affected": 1 if (is_anom and eid in affected_set) else 0,
                    "split_eligibility": eligibility,
                    "schema_version": SCHEMA_VERSION,
                })
        out.sort(key=lambda r: (r["ts_ms"], r["entity_id"]))
        return out

    pri_points = _build_points(pri_start, pri_end)
    sec_points = _build_points(sec_start, sec_end)

    inj_ms = int(gt.get("injected_at_ms") or 0)
    ver_ms = int(gt.get("effect_verified_at_ms") or 0)
    rev_ms = int(gt.get("reverted_at_ms") or 0)
    onset_delay = (ver_ms - inj_ms) if (inj_ms > 0 and ver_ms > 0) else -1

    exp_rows = [{
        "run_id": exp.run_id,
        "experiment_key": str(exp),
        "scenario_id": str(gt["scenario_id"]),
        "variant": str(gt["variant"]),
        "repeat_index": int(gt["repeat_index"]),
        "fault_type": str(gt["fault_type"]),
        "status": status,
        "split_eligibility": eligibility,
        "is_cascading": len(affected) > 0,
        "is_multi_host": len(set(target_hosts)) > 1,
        "onset_delay_ms": onset_delay,
        "injected_at_ms": inj_ms,
        "effect_verified_at_ms": ver_ms,
        "reverted_at_ms": rev_ms,
        "schema_version": SCHEMA_VERSION,
    }]

    rca_rows = [{
        "run_id": exp.run_id,
        "experiment_key": str(exp),
        "root_cause_entity_id": root_cause,
        "affected_entity_ids_json": json.dumps(affected),
        "split_eligibility": eligibility,
        "schema_version": SCHEMA_VERSION,
    }]

    p1_ref = write_parquet_atomic(store, f"{out_dir}/points_primary.parquet", pa.Table.from_pylist(pri_points, schema=_POINTS_SCHEMA))
    p2_ref = write_parquet_atomic(store, f"{out_dir}/points_secondary.parquet", pa.Table.from_pylist(sec_points, schema=_POINTS_SCHEMA))
    e_ref = write_parquet_atomic(store, f"{out_dir}/experiments.parquet", pa.Table.from_pylist(exp_rows, schema=_EXPERIMENTS_SCHEMA))
    r_ref = write_parquet_atomic(store, f"{out_dir}/rca_targets.parquet", pa.Table.from_pylist(rca_rows, schema=_RCA_TARGETS_SCHEMA))

    write_manifest(
        store,
        out_dir,
        Manifest(
            task_id=task_id,
            stage="labels",
            run_id=exp.run_id,
            experiment_key=str(exp),
            inputs=input_refs,
            definition_hashes=def_hashes,
            code_version=code_version,
            row_counts={
                "points_primary": len(pri_points),
                "points_secondary": len(sec_points),
                "experiments": len(exp_rows),
                "rca_targets": len(rca_rows),
            },
            outputs=[p1_ref, p2_ref, e_ref, r_ref],
        ),
    )
    return out_dir
