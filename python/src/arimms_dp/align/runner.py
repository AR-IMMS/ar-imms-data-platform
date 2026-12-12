from __future__ import annotations

import json
import math
from typing import Any

import pyarrow as pa

from arimms_dp.align.grid import derive_grid_from_l1_telemetry
from arimms_dp.config import Bundle, parse_duration_ms
from arimms_dp.io.layout import ExperimentKey, aligned_dir, normalized_dir
from arimms_dp.io.manifest import Manifest, is_committed, write_manifest
from arimms_dp.io.parquet_io import open_duckdb, read_parquet_table, write_parquet_atomic
from arimms_dp.io.store import ArtifactRef, LocalFSStore, Store
from arimms_dp.runtime.envelope import compute_task_id

SCHEMA_VERSION = "1.0"

_ALIGNED_METRICS_SCHEMA = pa.schema([
    ("ts_ms", pa.int64()),
    ("run_id", pa.string()),
    ("experiment_key", pa.string()),
    ("entity_id", pa.string()),
    ("entity_kind", pa.string()),
    ("host", pa.string()),
    ("service", pa.string()),
    ("container", pa.string()),
    ("metric_id", pa.string()),
    ("value", pa.float64()),
    ("obs_state", pa.string()),
    ("schema_version", pa.string()),
])

_AVAILABILITY_SCHEMA = pa.schema([
    ("run_id", pa.string()),
    ("experiment_key", pa.string()),
    ("entity_id", pa.string()),
    ("entity_kind", pa.string()),
    ("metric_id", pa.string()),
    ("supported", pa.bool_()),
    ("total_buckets", pa.int64()),
    ("observed_buckets", pa.int64()),
    ("filled_buckets", pa.int64()),
    ("gap_buckets", pa.int64()),
    ("unsupported_buckets", pa.int64()),
    ("not_applicable_buckets", pa.int64()),
    ("coverage_ratio", pa.float64()),
    ("schema_version", pa.string()),
])

_SPAN_RED_SCHEMA = pa.schema([
    ("ts_ms", pa.int64()),
    ("run_id", pa.string()),
    ("experiment_key", pa.string()),
    ("entity_id", pa.string()),
    ("service", pa.string()),
    ("span_count", pa.int64()),
    ("rps", pa.float64()),
    ("error_rate", pa.float64()),
    ("latency_p50_ms", pa.float64()),
    ("latency_p95_ms", pa.float64()),
    ("latency_p99_ms", pa.float64()),
    ("schema_version", pa.string()),
])


def _applies_to_entity(metric_spec: dict[str, Any], entity_os: str, entity_tags: list[str]) -> bool:
    applies = metric_spec.get("applies_to")
    if not applies:
        return True
    os_list = applies.get("os") or []
    if os_list and entity_os.lower() not in {x.lower() for x in os_list}:
        return False
    tags_any = applies.get("tags_any") or []
    if tags_any:
        ent_tag_set = set(entity_tags)
        if not any(t in ent_tag_set for t in tags_any):
            return False
    return True


def _agg_sql(agg: str) -> str:
    return {
        "mean": "AVG(value)",
        "max": "MAX(value)",
        "min": "MIN(value)",
        "sum": "SUM(value)",
        "last": "ARG_MAX(value, ts_ms)",
    }.get(agg, "AVG(value)")


def align_experiment(
    store: Store,
    bundle: Bundle,
    exp: ExperimentKey,
    step: str = "15s",
    window_start_ms: int | None = None,
    window_end_ms: int | None = None,
    code_version: str = "0.1.0",
    task_id: str = "",
) -> str:
    """Align L1 metrics and spans onto a unified UTC grid with explicit obs_state & availability."""
    if not isinstance(store, LocalFSStore):
        raise TypeError("align_experiment requires LocalFSStore")

    step_ms = parse_duration_ms(step)
    out_dir = aligned_dir(step, exp)

    # Collect only non-GT L1 input refs for manifest/idempotency.
    input_refs: list[ArtifactRef] = []
    for table in ("metrics", "spans", "topology_entities"):
        tdir = normalized_dir(table, exp)
        for f in store.list_files(tdir):
            if f.endswith(".parquet"):
                data = store.read_bytes(f)
                import hashlib
                input_refs.append(ArtifactRef(f, hashlib.sha256(data).hexdigest(), len(data)))

    def_hashes = {
        "bundle": bundle.bundle_hash,
        **{k: v for k, v in bundle.hashes.items() if k.startswith(("MetricDefinition/", "TopologyRules/"))},
    }
    if not task_id:
        task_id = compute_task_id(
            "align", "", input_refs, def_hashes, code_version,
            {"exp_key": str(exp), "step": step},
        )
    _, ok = is_committed(store, out_dir, expected_task_id=task_id)
    if ok:
        return out_dir

    grid = derive_grid_from_l1_telemetry(store, exp, step_ms, window_start_ms, window_end_ms)
    if not grid:
        raise ValueError(f"cannot derive non-empty alignment grid for {exp}")

    con = open_duckdb()
    try:
        # 1. Load topology entities (from L1 topology_entities, supplemented by observed L1 metrics/spans entities).
        entities: dict[str, dict[str, Any]] = {}
        topo_files = [
            (store.root_abs / f).as_posix()
            for f in store.list_files(normalized_dir("topology_entities", exp))
            if f.endswith(".parquet")
        ]
        if topo_files:
            rows = con.execute(
                "SELECT entity_id, kind, host, service, container, os, tags_json "
                "FROM read_parquet(?, union_by_name=true)",
                [topo_files],
            ).fetchall()
            for eid, kind, host, svc, cont, os_name, tags_json in rows:
                try:
                    tags = list(json.loads(tags_json or "[]"))
                except Exception:
                    tags = []
                entities[eid] = {
                    "entity_id": eid,
                    "entity_kind": kind,
                    "host": host or "",
                    "service": svc or "",
                    "container": cont or "",
                    "os": os_name or "",
                    "tags": tags,
                    "from_inventory": True,
                }

        # 2. Aggregate raw L1 metrics via DuckDB into (entity_id, metric_id, bucket_ts_ms).
        metric_files = [
            (store.root_abs / f).as_posix()
            for f in store.list_files(normalized_dir("metrics", exp))
            if f.endswith(".parquet")
        ]
        observed_map: dict[tuple[str, str], dict[int, float]] = {}
        if metric_files:
            # Discover any entities present in metrics even if missing from inventory.
            ent_rows = con.execute(
                "SELECT DISTINCT entity_id, entity_kind, host, service, container "
                "FROM read_parquet(?, union_by_name=true)",
                [metric_files],
            ).fetchall()
            for eid, kind, host, svc, cont in ent_rows:
                if eid not in entities:
                    entities[eid] = {
                        "entity_id": eid,
                        "entity_kind": kind,
                        "host": host or "",
                        "service": svc or "",
                        "container": cont or "",
                        "os": "",
                        "tags": [],
                        "from_inventory": False,
                    }

            # Bucket each metric according to its declared aggregation.
            by_agg: dict[str, list[str]] = {}
            for mid, mdef in bundle.metrics.items():
                agg = mdef["spec"].get("aggregation", "mean")
                by_agg.setdefault(agg, []).append(mid)

            for agg, mids in by_agg.items():
                agg_expr = _agg_sql(agg)
                placeholders = ",".join(["?"] * len(mids))
                q = (
                    f"SELECT entity_id, metric_id, (ts_ms // ?) * ? AS bucket_ms, {agg_expr} AS val "
                    f"FROM read_parquet(?, union_by_name=true) "
                    f"WHERE metric_id IN ({placeholders}) "
                    f"GROUP BY entity_id, metric_id, bucket_ms"
                )
                params: list[Any] = [step_ms, step_ms, metric_files, *mids]
                for eid, mid, bms, val in con.execute(q, params).fetchall():
                    if val is None or (isinstance(val, float) and math.isnan(val)):
                        continue
                    observed_map.setdefault((eid, mid), {})[int(bms)] = float(val)

        # 3. Build aligned metrics rows + availability catalogue with obs_state semantics.
        aligned_metric_rows: list[dict[str, Any]] = []
        avail_rows: list[dict[str, Any]] = []
        sorted_entity_ids = sorted(entities.keys())
        sorted_metric_ids = sorted(bundle.metrics.keys())

        for eid in sorted_entity_ids:
            ent = entities[eid]
            for mid in sorted_metric_ids:
                mspec = bundle.metrics[mid]["spec"]
                if mspec["entity"]["kind"] != ent["entity_kind"]:
                    continue

                series = observed_map.get((eid, mid), {})
                applies = _applies_to_entity(mspec, ent["os"], ent["tags"])
                required = bool(mspec.get("required", False))
                supported = applies and (required or len(series) > 0)

                fill_cfg = mspec.get("fill") or {"method": "none", "max_steps": 0}
                fill_method = fill_cfg.get("method", "none")
                max_steps = int(fill_cfg.get("max_steps", 0) or 0)

                first_obs_ts = min(series.keys()) if series else None
                last_obs_idx: int | None = None
                last_obs_val: float = float("nan")

                counts = {
                    "observed": 0,
                    "filled": 0,
                    "gap": 0,
                    "unsupported": 0,
                    "not_applicable": 0,
                }

                for g_idx, b_ts in enumerate(grid):
                    if not supported:
                        state = "unsupported"
                        val = float("nan")
                    elif b_ts in series:
                        state = "observed"
                        val = series[b_ts]
                        last_obs_idx = g_idx
                        last_obs_val = val
                    elif (
                        not ent["from_inventory"]
                        and first_obs_ts is not None
                        and b_ts < first_obs_ts
                    ):
                        state = "not_applicable"
                        val = float("nan")
                    elif (
                        fill_method == "ffill"
                        and last_obs_idx is not None
                        and (g_idx - last_obs_idx) <= max_steps
                    ):
                        state = "filled"
                        val = last_obs_val
                    else:
                        state = "gap"
                        val = float("nan")

                    counts[state] += 1
                    aligned_metric_rows.append({
                        "ts_ms": b_ts,
                        "run_id": exp.run_id,
                        "experiment_key": str(exp),
                        "entity_id": eid,
                        "entity_kind": ent["entity_kind"],
                        "host": ent["host"],
                        "service": ent["service"],
                        "container": ent["container"],
                        "metric_id": mid,
                        "value": val,
                        "obs_state": state,
                        "schema_version": SCHEMA_VERSION,
                    })

                total_b = len(grid)
                applicable = total_b - counts["unsupported"] - counts["not_applicable"]
                cov = (counts["observed"] + counts["filled"]) / applicable if applicable > 0 else 0.0
                avail_rows.append({
                    "run_id": exp.run_id,
                    "experiment_key": str(exp),
                    "entity_id": eid,
                    "entity_kind": ent["entity_kind"],
                    "metric_id": mid,
                    "supported": supported,
                    "total_buckets": total_b,
                    "observed_buckets": counts["observed"],
                    "filled_buckets": counts["filled"],
                    "gap_buckets": counts["gap"],
                    "unsupported_buckets": counts["unsupported"],
                    "not_applicable_buckets": counts["not_applicable"],
                    "coverage_ratio": float(cov),
                    "schema_version": SCHEMA_VERSION,
                })

        # 4. Compute aligned span_red via DuckDB onto the exact same grid x service entities.
        span_files = [
            (store.root_abs / f).as_posix()
            for f in store.list_files(normalized_dir("spans", exp))
            if f.endswith(".parquet")
        ]
        span_agg: dict[tuple[str, int], tuple[int, float, float, float, float]] = {}
        service_entities = [
            (eid, entities[eid]["service"] or eid.split(":")[-1])
            for eid in sorted_entity_ids
            if entities[eid]["entity_kind"] == "service"
        ]
        if span_files:
            q_spans = (
                "SELECT entity_id, service, (start_ts_ms // ?) * ? AS bucket_ms, "
                "COUNT(*) AS cnt, "
                "AVG(CASE WHEN status_code = 'STATUS_CODE_ERROR' OR http_status >= 500 THEN 1.0 ELSE 0.0 END) AS err_rate, "
                "QUANTILE_CONT(duration_ms, 0.50) AS p50, "
                "QUANTILE_CONT(duration_ms, 0.95) AS p95, "
                "QUANTILE_CONT(duration_ms, 0.99) AS p99 "
                "FROM read_parquet(?, union_by_name=true) "
                "GROUP BY entity_id, service, bucket_ms"
            )
            known_svc_ids = {eid for eid, _ in service_entities}
            for eid, svc, bms, cnt, er, p50, p95, p99 in con.execute(q_spans, [step_ms, step_ms, span_files]).fetchall():
                if eid not in known_svc_ids:
                    known_svc_ids.add(eid)
                    service_entities.append((eid, svc))
                span_agg[(eid, int(bms))] = (int(cnt), float(er), float(p50), float(p95), float(p99))

        service_entities.sort(key=lambda x: x[0])
        step_sec = step_ms / 1000.0
        span_red_rows: list[dict[str, Any]] = []
        for b_ts in grid:
            for eid, svc in service_entities:
                stats = span_agg.get((eid, b_ts))
                if stats is None:
                    cnt, er, p50, p95, p99 = 0, 0.0, 0.0, 0.0, 0.0
                else:
                    cnt, er, p50, p95, p99 = stats
                span_red_rows.append({
                    "ts_ms": b_ts,
                    "run_id": exp.run_id,
                    "experiment_key": str(exp),
                    "entity_id": eid,
                    "service": svc,
                    "span_count": cnt,
                    "rps": float(cnt) / step_sec,
                    "error_rate": er,
                    "latency_p50_ms": p50,
                    "latency_p95_ms": p95,
                    "latency_p99_ms": p99,
                    "schema_version": SCHEMA_VERSION,
                })
    finally:
        con.close()

    aligned_metric_rows.sort(key=lambda r: (r["ts_ms"], r["entity_id"], r["metric_id"]))
    avail_rows.sort(key=lambda r: (r["entity_id"], r["metric_id"]))
    span_red_rows.sort(key=lambda r: (r["ts_ms"], r["entity_id"]))

    m_ref = write_parquet_atomic(store, f"{out_dir}/metrics.parquet", pa.Table.from_pylist(aligned_metric_rows, schema=_ALIGNED_METRICS_SCHEMA))
    s_ref = write_parquet_atomic(store, f"{out_dir}/span_red.parquet", pa.Table.from_pylist(span_red_rows, schema=_SPAN_RED_SCHEMA))
    a_ref = write_parquet_atomic(store, f"{out_dir}/availability.parquet", pa.Table.from_pylist(avail_rows, schema=_AVAILABILITY_SCHEMA))

    write_manifest(
        store,
        out_dir,
        Manifest(
            task_id=task_id,
            stage="align",
            run_id=exp.run_id,
            experiment_key=str(exp),
            inputs=input_refs,
            definition_hashes=def_hashes,
            code_version=code_version,
            row_counts={
                "metrics": len(aligned_metric_rows),
                "span_red": len(span_red_rows),
                "availability": len(avail_rows),
                "grid_buckets": len(grid),
            },
            outputs=[m_ref, s_ref, a_ref],
        ),
    )
    return out_dir
