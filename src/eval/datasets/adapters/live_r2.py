"""Live R2/LocalFS telemetry/v1 Parquet adapter for normal-baseline golden snapshots."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path

import pyarrow.parquet as pq

from contracts.v1 import GoldenCaseGroundTruthV1
from eval.datasets.adapters.common import (
    GoldenCaseRef,
    build_base_hierarchy_graph,
    load_topology_enrichment,
    write_golden_snapshot,
)
from storage.store import Store

_DAY_MS = 86_400_000


def load_live_r2_normal_snapshot(
    store: Store,
    *,
    parquet_prefix: str = "telemetry/v1",
    snapshot_id: str = "snap-live-r2-normal-001",
    max_rows: int = 200,
    enrichment_path: Path | None = None,
) -> list[GoldenCaseRef]:
    """Read closed ``telemetry/v1`` Parquet rows into a normal-baseline golden snapshot."""
    enrichment = load_topology_enrichment(enrichment_path)
    cfg = enrichment["datasets"]["live_r2"]

    keys = sorted(k for k in store.list_files(parquet_prefix) if k.endswith(".parquet"))
    metrics_rows: list[dict] = []
    hosts_seen: set[str] = set()

    for key in keys[:4]:
        raw = store.read_bytes(key)
        table = pq.read_table(BytesIO(raw))
        cols = set(table.column_names)
        for row in table.to_pylist():
            if len(metrics_rows) >= max_rows:
                break
            node_id = str(row.get("node_id") or row.get("entity_id") or row.get("host_name") or "live-node-01")
            asset_ref = f"asset:{node_id}"
            hosts_seen.add(node_id)
            ts_val = row.get("ts_ms") or row.get("timestamp_ms") or 1_766_300_000_000
            metric_name = str(row.get("metric_name") or row.get("metric_id") or "cpu_usage")
            val_raw = row.get("value") if "value" in cols else 0.0
            try:
                val = float(val_raw)
            except (TypeError, ValueError):
                continue
            metrics_rows.append(
                {
                    "ts_ms": int(ts_val),
                    "asset_ref": asset_ref,
                    "node_id": node_id,
                    "metric_name": metric_name,
                    "value": val,
                    "labels_json": "{}",
                }
            )
        if len(metrics_rows) >= max_rows:
            break

    if not metrics_rows:
        # Empty prefix: return no snapshots rather than fabricating fake live R2 data.
        return []

    t_start = min(r["ts_ms"] for r in metrics_rows)
    macro_rows = [{**r, "ts_ms": max(0, r["ts_ms"] - _DAY_MS)} for r in metrics_rows]
    graph = build_base_hierarchy_graph(
        graph_version="live-r2-4edge-v1",
        site_ref=enrichment["default_site"]["ref"],
        room_ref=enrichment["default_room"]["ref"],
        rack_ref=cfg["rack_ref"],
        cooling_ref=cfg["cooling_ref"],
        hosts=[(f"asset:{nid}", nid) for nid in sorted(hosts_seen)],
        workloads=[],
    )
    gt = GoldenCaseGroundTruthV1(
        snapshot_id=snapshot_id,
        is_normal_case=True,
        fault_type="none",
        should_abstain=True,
    )
    return [
        write_golden_snapshot(
            store,
            dataset="live_r2",
            snapshot_id=snapshot_id,
            incident_id=f"inc-{snapshot_id}",
            t_true_start_ms=t_start,
            asset_graph=graph,
            metrics_meso=metrics_rows,
            metrics_macro_baseline=macro_rows,
            ground_truth=gt,
        )
    ]
