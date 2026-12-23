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
_HOUR_MS = 3_600_000
_MIN_BASELINE_GAP_MS = 18 * _HOUR_MS


def load_live_r2_normal_snapshot(
    store: Store,
    *,
    parquet_prefix: str = "telemetry/v1",
    snapshot_id: str = "snap-live-r2-normal-001",
    max_rows: int = 200,
    enrichment_path: Path | None = None,
) -> list[GoldenCaseRef]:
    """Read closed ``telemetry/v1`` Parquet rows into a normal-baseline golden snapshot.

    Requires genuinely separated prior-day history (>= 18h earlier than the latest
    1h meso window). Returns ``[]`` when insufficient real history exists instead of
    fabricating a self-shifted baseline.
    """
    enrichment = load_topology_enrichment(enrichment_path)
    cfg = enrichment["datasets"]["live_r2"]

    keys = sorted(k for k in store.list_files(parquet_prefix) if k.endswith(".parquet"))
    if not keys:
        return []

    all_rows: list[dict] = []
    max_scan_rows = max(2000, max_rows * 20)
    for key in keys[:48]:
        raw = store.read_bytes(key)
        table = pq.read_table(BytesIO(raw))
        cols = set(table.column_names)
        for row in table.to_pylist():
            if len(all_rows) >= max_scan_rows:
                break
            ts_raw = row.get("ts_ms") if "ts_ms" in cols else row.get("timestamp_ms")
            if ts_raw is None:
                continue
            val_raw = row.get("value") if "value" in cols else None
            if val_raw is None:
                continue
            try:
                ts_ms = int(ts_raw)
                val = float(val_raw)
            except (TypeError, ValueError):
                continue
            node_id = str(row.get("node_id") or row.get("entity_id") or row.get("host_name") or "live-node-01")
            metric_name = str(row.get("metric_name") or row.get("metric_id") or "cpu_usage")
            all_rows.append(
                {
                    "ts_ms": ts_ms,
                    "asset_ref": f"asset:{node_id}",
                    "node_id": node_id,
                    "metric_name": metric_name,
                    "value": val,
                    "labels_json": "{}",
                }
            )
        if len(all_rows) >= max_scan_rows:
            break

    if not all_rows:
        return []

    all_rows.sort(key=lambda r: r["ts_ms"])
    t_end = all_rows[-1]["ts_ms"]
    meso_start = t_end - _HOUR_MS
    meso_rows = [r for r in all_rows if r["ts_ms"] >= meso_start][:max_rows]
    if not meso_rows:
        return []

    meso_keys = {(r["asset_ref"], r["metric_name"]) for r in meso_rows}
    macro_lo = meso_start - _DAY_MS - _HOUR_MS
    macro_hi = min(t_end - _DAY_MS + _HOUR_MS, meso_start - _MIN_BASELINE_GAP_MS)
    macro_rows = [
        r
        for r in all_rows
        if macro_lo <= r["ts_ms"] <= macro_hi and (r["asset_ref"], r["metric_name"]) in meso_keys
    ]
    if not macro_rows:
        # Honest skip: do NOT fabricate macro baseline by shifting meso rows backward.
        return []

    hosts_seen = {r["node_id"] for r in meso_rows}
    t_start = min(r["ts_ms"] for r in meso_rows)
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
            metrics_meso=meso_rows,
            metrics_macro_baseline=macro_rows,
            ground_truth=gt,
        )
    ]
