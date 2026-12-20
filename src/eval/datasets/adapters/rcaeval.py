"""RCAEval lightweight subset adapter (max ~30-40 microservice fault cases)."""

from __future__ import annotations

import csv
import math
from pathlib import Path
from typing import Any

from contracts.v1 import GoldenCaseGroundTruthV1
from eval.datasets.adapters.common import (
    GoldenCaseRef,
    build_base_hierarchy_graph,
    load_topology_enrichment,
    write_golden_snapshot,
)
from storage.store import Store

_BASE_TS_MS = 1_766_000_000_000
_DAY_MS = 86_400_000


def _build_rcaeval_graph(enrichment: dict[str, Any]):
    cfg = enrichment["datasets"]["rcaeval"]
    services: dict[str, Any] = cfg["services"]
    hosts_seen: dict[str, str] = {}
    workloads: list[tuple[str, str, str]] = []
    deps: list[tuple[str, str]] = []
    for svc, spec in services.items():
        host_ref = str(spec["host_ref"])
        hosts_seen[host_ref] = host_ref.split(":", 1)[-1]
        wl_ref = f"workload:{svc}"
        workloads.append((wl_ref, svc, host_ref))
        for dst in spec.get("depends_on") or []:
            deps.append((wl_ref, f"workload:{dst}"))
    return build_base_hierarchy_graph(
        graph_version="rcaeval-4edge-v1",
        site_ref=enrichment["default_site"]["ref"],
        room_ref=enrichment["default_room"]["ref"],
        rack_ref=cfg["rack_ref"],
        cooling_ref=cfg["cooling_ref"],
        hosts=sorted(hosts_seen.items()),
        workloads=workloads,
        depends_on=deps,
    )


def load_rcaeval_subset(
    store: Store,
    root_dir: Path | None = None,
    *,
    max_cases: int = 35,
    enrichment_path: Path | None = None,
) -> list[GoldenCaseRef]:
    """Ingest up to ``max_cases`` RCAEval CSV fault directories into golden snapshots.

    When ``root_dir`` is omitted or missing, builds a compact representative 3-case
    subset fixture so offline CI and smoke tests stay deterministic and zero-download.
    """
    enrichment = load_topology_enrichment(enrichment_path)
    graph = _build_rcaeval_graph(enrichment)
    refs: list[GoldenCaseRef] = []

    if root_dir is not None and root_dir.exists():
        case_dirs = sorted(p for p in root_dir.rglob("data.csv"))[: max(1, max_cases)]
        for idx, csv_path in enumerate(case_dirs, start=1):
            case_dir = csv_path.parent
            fault_label = case_dir.parent.name
            svc_name = fault_label.split("_", 1)[0] if "_" in fault_label else fault_label
            fault_type = fault_label.split("_", 1)[1] if "_" in fault_label else "cpu"
            meso_rows: list[dict[str, Any]] = []
            macro_rows: list[dict[str, Any]] = []
            with csv_path.open("r", encoding="utf-8", newline="") as fh:
                reader = csv.DictReader(fh)
                for row_idx, row in enumerate(reader):
                    ts_raw = row.get("time")
                    ts_ms = int(float(ts_raw) * 1000) if ts_raw else (_BASE_TS_MS + row_idx * 15_000)
                    for col, val_str in row.items():
                        if col == "time" or val_str in (None, ""):
                            continue
                        try:
                            val = float(val_str)
                        except ValueError:
                            continue
                        if not math.isfinite(val):
                            continue
                        col_svc = col.split("_", 1)[0]
                        asset_ref = f"workload:{col_svc}"
                        target = macro_rows if row_idx < 10 else meso_rows
                        target.append(
                            {
                                "ts_ms": ts_ms - _DAY_MS if row_idx < 10 else ts_ms,
                                "asset_ref": asset_ref,
                                "node_id": col_svc,
                                "metric_name": col,
                                "value": val,
                                "labels_json": "{}",
                            }
                        )
            t_start = meso_rows[0]["ts_ms"] if meso_rows else _BASE_TS_MS
            snap_id = f"snap-rcaeval-{idx:03d}"
            gt = GoldenCaseGroundTruthV1(
                snapshot_id=snap_id,
                is_normal_case=False,
                fault_type=fault_type,
                t_inject_ms=t_start,
                root_cause_asset_ref=f"workload:{svc_name}",
                affected_asset_refs=[f"workload:{svc_name}"],
                expected_runbook_ids=[
                    "rb-node-high-cpu-load" if "cpu" in fault_type else "rb-service-latency-error-spike"
                ],
            )
            refs.append(
                write_golden_snapshot(
                    store,
                    dataset="rcaeval",
                    snapshot_id=snap_id,
                    incident_id=f"inc-rcaeval-{idx:03d}",
                    t_true_start_ms=t_start,
                    asset_graph=graph,
                    metrics_meso=meso_rows,
                    metrics_macro_baseline=macro_rows,
                    ground_truth=gt,
                )
            )
        if refs:
            return refs

    # Deterministic representative 3-case subset (no external downloads required).
    synthetic_specs = [
        ("001", "paymentservice", "cpu", "paymentservice_cpu", "rb-node-high-cpu-load"),
        ("002", "cartservice", "mem", "cartservice_mem", "rb-container-oom-killed"),
        ("003", "checkoutservice", "delay", "checkoutservice_latency", "rb-service-latency-error-spike"),
    ]
    for cid, root_svc, fault_type, metric_name, runbook_id in synthetic_specs:
        macro_rows = []
        meso_rows = []
        for i in range(20):
            ts_macro = _BASE_TS_MS - _DAY_MS + i * 15_000
            ts_meso = _BASE_TS_MS + i * 15_000
            base_val = 20.0 + (0.2 if i % 2 == 0 else -0.2)
            # Root service spikes early; upstream frontend exhibits delayed symptom.
            root_val = base_val if i < 6 else 92.0 + (i - 6) * 0.5
            fe_val = base_val if i < 12 else 68.0
            for svc, val in ((root_svc, root_val), ("frontend", fe_val)):
                macro_rows.append(
                    {
                        "ts_ms": ts_macro,
                        "asset_ref": f"workload:{svc}",
                        "node_id": svc,
                        "metric_name": metric_name if svc == root_svc else "frontend_latency_ms",
                        "value": base_val,
                        "labels_json": "{}",
                    }
                )
                meso_rows.append(
                    {
                        "ts_ms": ts_meso,
                        "asset_ref": f"workload:{svc}",
                        "node_id": svc,
                        "metric_name": metric_name if svc == root_svc else "frontend_latency_ms",
                        "value": val,
                        "labels_json": "{}",
                    }
                )
        snap_id = f"snap-rcaeval-{cid}"
        gt = GoldenCaseGroundTruthV1(
            snapshot_id=snap_id,
            is_normal_case=False,
            fault_type=fault_type,
            t_inject_ms=_BASE_TS_MS + 6 * 15_000,
            root_cause_asset_ref=f"workload:{root_svc}",
            affected_asset_refs=[f"workload:{root_svc}", "workload:frontend"],
            expected_runbook_ids=[runbook_id],
        )
        refs.append(
            write_golden_snapshot(
                store,
                dataset="rcaeval",
                snapshot_id=snap_id,
                incident_id=f"inc-rcaeval-{cid}",
                t_true_start_ms=_BASE_TS_MS,
                asset_graph=graph,
                metrics_meso=meso_rows,
                metrics_macro_baseline=macro_rows,
                ground_truth=gt,
            )
        )
    return refs
