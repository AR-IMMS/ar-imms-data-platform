from __future__ import annotations

import fnmatch
import hashlib
from typing import Any

import numpy as np
import pyarrow as pa

from arimms_dp.config import Bundle, parse_duration_ms
from arimms_dp.features.registry import get_plugin
from arimms_dp.features.transforms import (
    causal_delta,
    trailing_robust_zscore,
    trailing_rolling_mean,
    trailing_rolling_std,
)
from arimms_dp.io.aligned_reader import AlignedReader
from arimms_dp.io.layout import ExperimentKey, aligned_dir, features_dir
from arimms_dp.io.manifest import ENRICH_MANIFEST_FILENAME, Manifest, is_committed, read_manifest, write_manifest
from arimms_dp.io.parquet_io import write_parquet_atomic
from arimms_dp.io.store import ArtifactRef, Store
from arimms_dp.runtime.envelope import compute_task_id

SCHEMA_VERSION = "1.0"

FORBIDDEN_FEATURE_TOKENS = (
    "scenario",
    "variant",
    "fault",
    "phase",
    "label",
    "root_cause",
    "remediable",
    "injected_at",
    "reverted_at",
    "effect_verified",
    "y_anomaly",
    "y_entity",
    "split_eligibility",
)


def _metric_col_prefix(metric_id: str) -> str:
    return "m__" + metric_id.replace(".", "_")


def _select_metric_ids(bundle: Bundle, patterns: list[str]) -> list[str]:
    if not patterns:
        return sorted(bundle.metrics.keys())
    selected = []
    for mid in sorted(bundle.metrics.keys()):
        if any(fnmatch.fnmatch(mid, pat) for pat in patterns):
            selected.append(mid)
    return selected


def assert_column_hygiene(columns: list[str]) -> None:
    for col in columns:
        low = col.lower()
        if low.startswith("y_"):
            raise ValueError(f"forbidden label column prefix in features: {col!r}")
        for tok in FORBIDDEN_FEATURE_TOKENS:
            if tok in low:
                raise ValueError(f"forbidden ground-truth/label token {tok!r} in feature column {col!r}")


def build_features(
    store: Store,
    aligned_reader: AlignedReader,
    bundle: Bundle,
    exp: ExperimentKey,
    feature_set_id: str = "base",
    code_version: str = "0.1.0",
    task_id: str = "",
) -> str:
    """Compute strictly causal L3a features using ONLY AlignedReader (zero GT/label access)."""
    if feature_set_id not in bundle.features:
        raise KeyError(f"unknown FeatureSet {feature_set_id!r}")
    fs_def = bundle.features[feature_set_id]
    fs_spec = fs_def["spec"]
    if not fs_spec.get("causal", False):
        raise ValueError(f"FeatureSet {feature_set_id!r} must enforce causal: true")

    step = str(fs_spec["step"])
    if step != aligned_reader.step:
        raise ValueError(f"FeatureSet step {step!r} != AlignedReader step {aligned_reader.step!r}")
    step_ms = parse_duration_ms(step)

    fs_key = f"FeatureSet/{feature_set_id}"
    short8 = bundle.short8[fs_key]
    out_dir = features_dir(feature_set_id, short8, exp)

    # Collect L2 input manifest artifacts for deterministic TaskID & idempotency.
    l2_dir = aligned_dir(step, exp)
    input_refs: list[ArtifactRef] = []
    for mfile in ("_MANIFEST.json", ENRICH_MANIFEST_FILENAME):
        if store.exists(f"{l2_dir}/{mfile}"):
            m = read_manifest(store, l2_dir, filename=mfile)
            input_refs.extend(m.outputs)

    def_hashes = {
        "bundle": bundle.bundle_hash,
        fs_key: bundle.hashes[fs_key],
    }
    if not task_id:
        task_id = compute_task_id(
            "features", "", input_refs, def_hashes, code_version,
            {"exp_key": str(exp), "feature_set_id": feature_set_id},
        )
    _, ok = is_committed(store, out_dir, expected_task_id=task_id)
    if ok:
        return out_dir

    # Read L2 tables exclusively via AlignedReader.
    m_table = aligned_reader.read_metrics(exp)
    s_table = aligned_reader.read_span_red(exp)
    l_table = aligned_reader.read_log_counts(exp)
    topo_ent_table = aligned_reader.read_topology_entities(exp)

    grid = sorted({int(x) for x in m_table.column("ts_ms").to_pylist()})
    if not grid:
        raise ValueError(f"empty aligned grid for {exp}")

    entities: dict[str, str] = {}
    for eid, kind in zip(
        topo_ent_table.column("entity_id").to_pylist(),
        topo_ent_table.column("kind").to_pylist(),
    ):
        entities[str(eid)] = str(kind)
    for eid, kind in zip(
        m_table.column("entity_id").to_pylist(),
        m_table.column("entity_kind").to_pylist(),
    ):
        entities.setdefault(str(eid), str(kind))

    sorted_entities = sorted(entities.keys())
    metric_patterns = list((fs_spec.get("inputs") or {}).get("metrics") or [])
    selected_metrics = _select_metric_ids(bundle, metric_patterns)

    # Index aligned metrics by (entity_id, metric_id, ts_ms) -> (value, obs_state)
    metric_vals: dict[tuple[str, str, int], tuple[float, str]] = {}
    for ts_ms, eid, mid, val, state in zip(
        m_table.column("ts_ms").to_pylist(),
        m_table.column("entity_id").to_pylist(),
        m_table.column("metric_id").to_pylist(),
        m_table.column("value").to_pylist(),
        m_table.column("obs_state").to_pylist(),
    ):
        metric_vals[(str(eid), str(mid), int(ts_ms))] = (
            float(val) if val is not None else float("nan"),
            str(state),
        )

    # Index span RED by (entity_id, ts_ms)
    span_map: dict[tuple[str, int], dict[str, float]] = {}
    for ts_ms, eid, rps, er, p50, p95, p99 in zip(
        s_table.column("ts_ms").to_pylist(),
        s_table.column("entity_id").to_pylist(),
        s_table.column("rps").to_pylist(),
        s_table.column("error_rate").to_pylist(),
        s_table.column("latency_p50_ms").to_pylist(),
        s_table.column("latency_p95_ms").to_pylist(),
        s_table.column("latency_p99_ms").to_pylist(),
    ):
        span_map[(str(eid), int(ts_ms))] = {
            "rps": float(rps),
            "error_rate": float(er),
            "latency_p50_ms": float(p50),
            "latency_p95_ms": float(p95),
            "latency_p99_ms": float(p99),
        }

    # Index log counts by (entity_id, ts_ms) for causal novelty + severity sums
    log_bucket: dict[tuple[str, int], list[tuple[str, str, int]]] = {}
    for ts_ms, eid, sev, tid, cnt in zip(
        l_table.column("ts_ms").to_pylist(),
        l_table.column("entity_id").to_pylist(),
        l_table.column("severity").to_pylist(),
        l_table.column("template_id").to_pylist(),
        l_table.column("count").to_pylist(),
    ):
        log_bucket.setdefault((str(eid), int(ts_ms)), []).append((str(sev), str(tid), int(cnt)))

    transforms = list(fs_spec.get("transforms") or [])
    n_grid = len(grid)
    rows: list[dict[str, Any]] = []

    for eid in sorted_entities:
        ekind = entities[eid]
        per_ts: list[dict[str, Any]] = [
            {
                "ts_ms": ts_ms,
                "run_id": exp.run_id,
                "experiment_key": str(exp),
                "entity_id": eid,
                "entity_kind": ekind,
                "schema_version": SCHEMA_VERSION,
            }
            for ts_ms in grid
        ]

        # Metric transforms (strictly causal per entity)
        for mid in selected_metrics:
            prefix = _metric_col_prefix(mid)
            arr = np.full(n_grid, np.nan, dtype=np.float64)
            is_gap = np.zeros(n_grid, dtype=np.float64)
            is_unsup = np.zeros(n_grid, dtype=np.float64)
            is_filled = np.zeros(n_grid, dtype=np.float64)

            for i, ts_ms in enumerate(grid):
                entry = metric_vals.get((eid, mid, ts_ms))
                if entry is None:
                    # Metric kind doesn't match entity kind => unsupported
                    is_unsup[i] = 1.0
                    continue
                val, state = entry
                arr[i] = val
                if state == "gap":
                    is_gap[i] = 1.0
                elif state == "unsupported":
                    is_unsup[i] = 1.0
                elif state == "filled":
                    is_filled[i] = 1.0

            for tr in transforms:
                op = tr["op"]
                if op == "value":
                    col = f"{prefix}__value"
                    for i in range(n_grid):
                        per_ts[i][col] = float(arr[i])
                elif op == "rolling_mean":
                    for w_str in tr.get("windows", []):
                        w_steps = max(1, parse_duration_ms(str(w_str)) // step_ms)
                        res = trailing_rolling_mean(arr, w_steps)
                        col = f"{prefix}__rolling_mean_{w_str}"
                        for i in range(n_grid):
                            per_ts[i][col] = float(res[i])
                elif op == "rolling_std":
                    for w_str in tr.get("windows", []):
                        w_steps = max(1, parse_duration_ms(str(w_str)) // step_ms)
                        res = trailing_rolling_std(arr, w_steps)
                        col = f"{prefix}__rolling_std_{w_str}"
                        for i in range(n_grid):
                            per_ts[i][col] = float(res[i])
                elif op == "robust_zscore":
                    w_str = str(tr.get("window", "10m"))
                    w_steps = max(1, parse_duration_ms(w_str) // step_ms)
                    res = trailing_robust_zscore(arr, w_steps)
                    col = f"{prefix}__robust_zscore_{w_str}"
                    for i in range(n_grid):
                        per_ts[i][col] = float(res[i])
                elif op == "delta":
                    for lag in tr.get("lags", []):
                        res = causal_delta(arr, int(lag))
                        col = f"{prefix}__delta_{int(lag)}"
                        for i in range(n_grid):
                            per_ts[i][col] = float(res[i])
                elif op == "missing_mask":
                    for i in range(n_grid):
                        per_ts[i][f"{prefix}__is_gap"] = float(is_gap[i])
                        per_ts[i][f"{prefix}__is_unsupported"] = float(is_unsup[i])
                        per_ts[i][f"{prefix}__is_filled"] = float(is_filled[i])

        # Log counts & causal template novelty
        if (fs_spec.get("inputs") or {}).get("log_counts", False):
            seen_templates: set[str] = set()
            for i, ts_ms in enumerate(grid):
                items = log_bucket.get((eid, ts_ms), [])
                tot = 0
                errs = 0
                uniq_t: set[str] = set()
                novel = 0
                for sev, tid, cnt in items:
                    tot += cnt
                    if sev in {"error", "fatal", "critical"}:
                        errs += cnt
                    uniq_t.add(tid)
                    if tid not in seen_templates:
                        seen_templates.add(tid)
                        novel += 1
                per_ts[i]["log__total_count"] = float(tot)
                per_ts[i]["log__error_count"] = float(errs)
                per_ts[i]["log__unique_templates"] = float(len(uniq_t))
                per_ts[i]["log__novel_template_count"] = float(novel)

        # Span RED features
        if (fs_spec.get("inputs") or {}).get("span_red", False):
            for i, ts_ms in enumerate(grid):
                sp = span_map.get((eid, ts_ms))
                if sp is None:
                    val_d = 0.0 if ekind == "service" else float("nan")
                    per_ts[i]["span__rps"] = val_d
                    per_ts[i]["span__error_rate"] = val_d
                    per_ts[i]["span__latency_p50_ms"] = val_d
                    per_ts[i]["span__latency_p95_ms"] = val_d
                    per_ts[i]["span__latency_p99_ms"] = val_d
                else:
                    per_ts[i]["span__rps"] = sp["rps"]
                    per_ts[i]["span__error_rate"] = sp["error_rate"]
                    per_ts[i]["span__latency_p50_ms"] = sp["latency_p50_ms"]
                    per_ts[i]["span__latency_p95_ms"] = sp["latency_p95_ms"]
                    per_ts[i]["span__latency_p99_ms"] = sp["latency_p99_ms"]

        rows.extend(per_ts)

    rows.sort(key=lambda r: (r["ts_ms"], r["entity_id"]))

    # Optional declarative plugins
    if fs_spec.get("plugins"):
        base_tbl = pa.Table.from_pylist(rows)
        for plugin_name in fs_spec["plugins"]:
            fn = get_plugin(str(plugin_name))
            extra = fn(base_tbl)
            for col_name, col_vals in extra.items():
                for r, v in zip(rows, col_vals):
                    r[col_name] = float(v)

    col_names = list(rows[0].keys()) if rows else []
    assert_column_hygiene(col_names)

    # Deterministic column ordering: join keys first, then sorted feature columns.
    id_cols = ["ts_ms", "run_id", "experiment_key", "entity_id", "entity_kind", "schema_version"]
    feat_cols = sorted(c for c in col_names if c not in id_cols)
    schema = pa.schema(
        [
            ("ts_ms", pa.int64()),
            ("run_id", pa.string()),
            ("experiment_key", pa.string()),
            ("entity_id", pa.string()),
            ("entity_kind", pa.string()),
            ("schema_version", pa.string()),
            *[(c, pa.float64()) for c in feat_cols],
        ]
    )
    table = pa.Table.from_pylist(rows, schema=schema)
    ref = write_parquet_atomic(store, f"{out_dir}/features.parquet", table)

    write_manifest(
        store,
        out_dir,
        Manifest(
            task_id=task_id,
            stage="features",
            run_id=exp.run_id,
            experiment_key=str(exp),
            inputs=input_refs,
            definition_hashes=def_hashes,
            code_version=code_version,
            row_counts={"features": table.num_rows, "feature_columns": len(feat_cols)},
            outputs=[ref],
        ),
    )
    return out_dir
