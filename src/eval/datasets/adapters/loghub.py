"""LogHub sample error-burst adapter (HDFS / BGL / OpenStack structured logs)."""

from __future__ import annotations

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

_BASE_TS_MS = 1_766_200_000_000


def load_loghub_subset(
    store: Store,
    log_file: Path | None = None,
    *,
    max_lines: int = 200,
    enrichment_path: Path | None = None,
) -> list[GoldenCaseRef]:
    """Convert a lightweight LogHub error burst sample into an IncidentSnapshotV1."""
    enrichment = load_topology_enrichment(enrichment_path)
    cfg = enrichment["datasets"]["loghub"]
    hosts_cfg: dict[str, Any] = cfg["hosts"]
    hosts = [(str(v["host_ref"]), name) for name, v in hosts_cfg.items()]
    workloads = [
        (str(v["workload_ref"]), name, str(v["host_ref"])) for name, v in hosts_cfg.items()
    ]
    graph = build_base_hierarchy_graph(
        graph_version="loghub-4edge-v1",
        site_ref=enrichment["default_site"]["ref"],
        room_ref=enrichment["default_room"]["ref"],
        rack_ref=cfg["rack_ref"],
        cooling_ref=cfg["cooling_ref"],
        hosts=hosts,
        workloads=workloads,
    )

    logs_rows: list[dict[str, Any]] = []
    if log_file is not None and log_file.exists():
        raw_lines = log_file.read_text(encoding="utf-8", errors="ignore").splitlines()[
            : max(1, max_lines)
        ]
        for i, line in enumerate(raw_lines):
            if not line.strip():
                continue
            upper = line.upper()
            severity = (
                "error"
                if any(k in upper for k in ("ERROR", "FATAL", "FAIL", "EXCEPTION"))
                else "info"
            )
            logs_rows.append(
                {
                    "ts_ms": _BASE_TS_MS + i * 1000,
                    "asset_ref": "workload:hdfs-namenode",
                    "node_id": "hdfs-nn-01",
                    "service": "hdfs-namenode",
                    "severity": severity,
                    "body": line[:500],
                    "trace_id": "",
                }
            )
    else:
        # Built-in representative HDFS/BGL error burst sample.
        for i in range(18):
            is_burst = i >= 6
            logs_rows.append(
                {
                    "ts_ms": _BASE_TS_MS + i * 1000,
                    "asset_ref": "workload:hdfs-namenode",
                    "node_id": "hdfs-nn-01",
                    "service": "hdfs-namenode",
                    "severity": "error" if is_burst else "info",
                    "body": (
                        f"ERROR dfs.DataNode: Failed to transfer block blk_{1000 + i} timeout exceeded"
                        if is_burst
                        else f"INFO dfs.NameNode: Heartbeat ok seq={i}"
                    ),
                    "trace_id": "",
                }
            )

    snap_id = "snap-loghub-001"
    gt = GoldenCaseGroundTruthV1(
        snapshot_id=snap_id,
        is_normal_case=False,
        fault_type="log_error_burst",
        t_inject_ms=_BASE_TS_MS + 6_000,
        root_cause_asset_ref="workload:hdfs-namenode",
        affected_asset_refs=["workload:hdfs-namenode"],
        expected_runbook_ids=["rb-service-latency-error-spike"],
    )
    return [
        write_golden_snapshot(
            store,
            dataset="loghub",
            snapshot_id=snap_id,
            incident_id="inc-loghub-001",
            t_true_start_ms=_BASE_TS_MS,
            asset_graph=graph,
            metrics_meso=[],
            metrics_macro_baseline=[],
            logs_micro=logs_rows,
            ground_truth=gt,
            missing_sources=["metrics", "traces"],
        )
    ]
