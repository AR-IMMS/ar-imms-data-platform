from __future__ import annotations

import hashlib
from collections import Counter
from typing import Any

import pyarrow as pa

from arimms_dp.config import Bundle, parse_duration_ms
from arimms_dp.enrich.drain import mine_templates_invariant
from arimms_dp.io.layout import ExperimentKey, aligned_dir, normalized_dir
from arimms_dp.io.manifest import ENRICH_MANIFEST_FILENAME, Manifest, is_committed, write_manifest
from arimms_dp.io.parquet_io import open_duckdb, read_parquet_table, write_parquet_atomic
from arimms_dp.io.store import ArtifactRef, LocalFSStore, Store
from arimms_dp.runtime.envelope import compute_task_id

SCHEMA_VERSION = "1.0"

_LOG_COUNTS_SCHEMA = pa.schema([
    ("ts_ms", pa.int64()),
    ("run_id", pa.string()),
    ("experiment_key", pa.string()),
    ("entity_id", pa.string()),
    ("service", pa.string()),
    ("severity", pa.string()),
    ("template_id", pa.string()),
    ("template_pattern", pa.string()),
    ("count", pa.int64()),
    ("schema_version", pa.string()),
])

_TEMPLATE_CATALOG_SCHEMA = pa.schema([
    ("template_id", pa.string()),
    ("template_pattern", pa.string()),
    ("total_count", pa.int64()),
    ("schema_version", pa.string()),
])

_TOPO_ENT_SCHEMA = pa.schema([
    ("run_id", pa.string()),
    ("experiment_key", pa.string()),
    ("entity_id", pa.string()),
    ("kind", pa.string()),
    ("host", pa.string()),
    ("service", pa.string()),
    ("container", pa.string()),
    ("os", pa.string()),
    ("tags_json", pa.string()),
    ("source", pa.string()),
    ("schema_version", pa.string()),
])

_TOPO_EDGE_SCHEMA = pa.schema([
    ("run_id", pa.string()),
    ("experiment_key", pa.string()),
    ("src_entity_id", pa.string()),
    ("dst_entity_id", pa.string()),
    ("kind", pa.string()),
    ("weight", pa.float64()),
    ("evidence", pa.string()),
    ("schema_version", pa.string()),
])


def enrich_experiment(
    store: Store,
    bundle: Bundle,
    exp: ExperimentKey,
    step: str = "15s",
    code_version: str = "0.1.0",
    task_id: str = "",
) -> str:
    """Enrich L2 aligned partition with Drain3 sha256_12 log counts and consolidated topology."""
    if not isinstance(store, LocalFSStore):
        raise TypeError("enrich_experiment requires LocalFSStore")

    step_ms = parse_duration_ms(step)
    out_dir = aligned_dir(step, exp)

    # Read aligned metrics to obtain exact L2 grid timestamps without touching GT.
    aligned_metrics = read_parquet_table(store, f"{out_dir}/metrics.parquet")
    grid = sorted({int(x) for x in aligned_metrics.column("ts_ms").to_pylist()})

    input_refs: list[ArtifactRef] = []
    for rel in [f"{out_dir}/metrics.parquet"]:
        b = store.read_bytes(rel)
        input_refs.append(ArtifactRef(rel, hashlib.sha256(b).hexdigest(), len(b)))
    for table in ("logs", "topology_entities", "topology_edges"):
        for f in store.list_files(normalized_dir(table, exp)):
            if f.endswith(".parquet"):
                b = store.read_bytes(f)
                input_refs.append(ArtifactRef(f, hashlib.sha256(b).hexdigest(), len(b)))

    def_hashes = {
        "bundle": bundle.bundle_hash,
        **{k: v for k, v in bundle.hashes.items() if k.startswith(("LogStreamDefinition/", "TopologyRules/"))},
    }
    if not task_id:
        task_id = compute_task_id(
            "enrich", "", input_refs, def_hashes, code_version,
            {"exp_key": str(exp), "step": step},
        )
    _, ok = is_committed(store, out_dir, expected_task_id=task_id, filename=ENRICH_MANIFEST_FILENAME)
    if ok:
        return out_dir

    # Drain3 params from definition
    sim_th, depth = 0.4, 4
    for ldef in bundle.log_streams.values():
        tmpl = ldef["spec"].get("templates", {})
        sim_th = float(tmpl.get("sim_th", sim_th))
        depth = int(tmpl.get("depth", depth))
        break

    con = open_duckdb()
    try:
        # 1. Consolidate topology entities & edges (inventory + span calls)
        ent_files = [
            (store.root_abs / f).as_posix()
            for f in store.list_files(normalized_dir("topology_entities", exp))
            if f.endswith(".parquet")
        ]
        topo_ent_rows: list[dict[str, Any]] = []
        if ent_files:
            q_ent = (
                "SELECT DISTINCT entity_id, kind, host, service, container, os, tags_json, source "
                "FROM read_parquet(?, union_by_name=true) ORDER BY entity_id"
            )
            for eid, kind, host, svc, cont, os_name, tags_json, src in con.execute(q_ent, [ent_files]).fetchall():
                topo_ent_rows.append({
                    "run_id": exp.run_id,
                    "experiment_key": str(exp),
                    "entity_id": eid,
                    "kind": kind,
                    "host": host or "",
                    "service": svc or "",
                    "container": cont or "",
                    "os": os_name or "",
                    "tags_json": tags_json or "[]",
                    "source": src or "inventory",
                    "schema_version": SCHEMA_VERSION,
                })

        edge_files = [
            (store.root_abs / f).as_posix()
            for f in store.list_files(normalized_dir("topology_edges", exp))
            if f.endswith(".parquet")
        ]
        topo_edge_rows: list[dict[str, Any]] = []
        if edge_files:
            q_edge = (
                "SELECT src_entity_id, dst_entity_id, kind, SUM(weight) AS weight, MIN(evidence) AS evidence "
                "FROM read_parquet(?, union_by_name=true) "
                "GROUP BY src_entity_id, dst_entity_id, kind "
                "ORDER BY src_entity_id, dst_entity_id, kind"
            )
            for src, dst, kind, wt, ev in con.execute(q_edge, [edge_files]).fetchall():
                topo_edge_rows.append({
                    "run_id": exp.run_id,
                    "experiment_key": str(exp),
                    "src_entity_id": src,
                    "dst_entity_id": dst,
                    "kind": kind,
                    "weight": float(wt),
                    "evidence": ev or "inventory",
                    "schema_version": SCHEMA_VERSION,
                })

        # 2. Mine log templates & align counts onto the exact L2 grid
        log_files = [
            (store.root_abs / f).as_posix()
            for f in store.list_files(normalized_dir("logs", exp))
            if f.endswith(".parquet")
        ]
        raw_logs: list[tuple[int, str, str, str, str]] = []
        if log_files:
            q_logs = (
                "SELECT (ts_ms // ?) * ? AS bucket_ms, entity_id, service, severity, body "
                "FROM read_parquet(?, union_by_name=true)"
            )
            for bms, eid, svc, sev, body in con.execute(q_logs, [step_ms, step_ms, log_files]).fetchall():
                raw_logs.append((int(bms), eid or "", svc or "", (sev or "info").lower(), body or ""))
    finally:
        con.close()

    mined = mine_templates_invariant([r[4] for r in raw_logs], sim_th=sim_th, depth=depth)
    bucket_counts: Counter[tuple[int, str, str, str, str, str]] = Counter()
    template_totals: Counter[tuple[str, str]] = Counter()
    grid_set = set(grid)

    for (bms, eid, svc, sev, _), tmpl in zip(raw_logs, mined):
        if bms not in grid_set:
            continue
        bucket_counts[(bms, eid, svc, sev, tmpl.template_id, tmpl.pattern)] += 1
        template_totals[(tmpl.template_id, tmpl.pattern)] += 1

    log_count_rows = [
        {
            "ts_ms": bms,
            "run_id": exp.run_id,
            "experiment_key": str(exp),
            "entity_id": eid,
            "service": svc,
            "severity": sev,
            "template_id": tid,
            "template_pattern": pat,
            "count": cnt,
            "schema_version": SCHEMA_VERSION,
        }
        for (bms, eid, svc, sev, tid, pat), cnt in sorted(bucket_counts.items())
    ]

    catalog_rows = [
        {
            "template_id": tid,
            "template_pattern": pat,
            "total_count": cnt,
            "schema_version": SCHEMA_VERSION,
        }
        for (tid, pat), cnt in sorted(template_totals.items())
    ]

    lc_ref = write_parquet_atomic(store, f"{out_dir}/log_counts.parquet", pa.Table.from_pylist(log_count_rows, schema=_LOG_COUNTS_SCHEMA))
    tc_ref = write_parquet_atomic(store, f"{out_dir}/template_catalog.parquet", pa.Table.from_pylist(catalog_rows, schema=_TEMPLATE_CATALOG_SCHEMA))
    te_ref = write_parquet_atomic(store, f"{out_dir}/topology_entities.parquet", pa.Table.from_pylist(topo_ent_rows, schema=_TOPO_ENT_SCHEMA))
    ted_ref = write_parquet_atomic(store, f"{out_dir}/topology_edges.parquet", pa.Table.from_pylist(topo_edge_rows, schema=_TOPO_EDGE_SCHEMA))

    write_manifest(
        store,
        out_dir,
        Manifest(
            task_id=task_id,
            stage="enrich",
            run_id=exp.run_id,
            experiment_key=str(exp),
            inputs=input_refs,
            definition_hashes=def_hashes,
            code_version=code_version,
            row_counts={
                "log_counts": len(log_count_rows),
                "templates": len(catalog_rows),
                "topology_entities": len(topo_ent_rows),
                "topology_edges": len(topo_edge_rows),
            },
            outputs=[lc_ref, tc_ref, te_ref, ted_ref],
        ),
        filename=ENRICH_MANIFEST_FILENAME,
    )
    return out_dir
