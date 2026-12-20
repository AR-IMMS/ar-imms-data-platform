"""SMD (Server Machine Dataset) 5-7 day subset adapter for normal + anomaly windows."""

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

_BASE_TS_MS = 1_766_100_000_000
_DAY_MS = 86_400_000


def load_smd_subset(
    store: Store,
    root_dir: Path | None = None,
    *,
    max_days: int = 7,
    enrichment_path: Path | None = None,
) -> list[GoldenCaseRef]:
    """Ingest a lightweight SMD subset (<= ``max_days`` days) into golden snapshots."""
    enrichment = load_topology_enrichment(enrichment_path)
    cfg = enrichment["datasets"]["smd"]
    machines: dict[str, Any] = cfg["machines"]
    hosts = [(str(m["host_ref"]), name) for name, m in machines.items()]
    workloads = [
        (str(m["workload_ref"]), name, str(m["host_ref"])) for name, m in machines.items()
    ]
    graph = build_base_hierarchy_graph(
        graph_version="smd-4edge-v1",
        site_ref=enrichment["default_site"]["ref"],
        room_ref=enrichment["default_room"]["ref"],
        rack_ref=cfg["rack_ref"],
        cooling_ref=cfg["cooling_ref"],
        hosts=hosts,
        workloads=workloads,
    )

    refs: list[GoldenCaseRef] = []
    if root_dir is not None and root_dir.exists():
        max_rows = max(1, max_days) * 1440  # 1-minute SMD samples
        test_files = sorted((root_dir / "test").glob("*.txt"))[:2]
        for idx, tf in enumerate(test_files, start=1):
            machine_id = tf.stem
            host_ref = str(machines.get(machine_id, {}).get("host_ref", f"asset:srv-smd-{idx}"))
            train_file = root_dir / "train" / tf.name
            label_file = root_dir / "test_label" / tf.name
            train_lines = (
                train_file.read_text(encoding="utf-8").splitlines()[:200]
                if train_file.exists()
                else []
            )
            test_lines = tf.read_text(encoding="utf-8").splitlines()[: min(200, max_rows)]
            labels = (
                [int(x.strip()) for x in label_file.read_text(encoding="utf-8").splitlines()[: len(test_lines)]]
                if label_file.exists()
                else [0] * len(test_lines)
            )
            macro_rows = [
                {
                    "ts_ms": _BASE_TS_MS - _DAY_MS + i * 60_000,
                    "asset_ref": host_ref,
                    "node_id": machine_id,
                    "metric_name": "smd_dim_0",
                    "value": float(line.split(",")[0]),
                    "labels_json": "{}",
                }
                for i, line in enumerate(train_lines)
                if line.strip()
            ]
            meso_rows = [
                {
                    "ts_ms": _BASE_TS_MS + i * 60_000,
                    "asset_ref": host_ref,
                    "node_id": machine_id,
                    "metric_name": "smd_dim_0",
                    "value": float(line.split(",")[0]),
                    "labels_json": "{}",
                }
                for i, line in enumerate(test_lines)
                if line.strip()
            ]
            has_anom = any(labels)
            snap_id = f"snap-smd-{idx:03d}"
            gt = GoldenCaseGroundTruthV1(
                snapshot_id=snap_id,
                is_normal_case=not has_anom,
                fault_type="smd_anomaly" if has_anom else "none",
                t_inject_ms=(_BASE_TS_MS + labels.index(1) * 60_000) if has_anom else None,
                root_cause_asset_ref=host_ref if has_anom else None,
                affected_asset_refs=[host_ref] if has_anom else [],
                expected_runbook_ids=["rb-node-high-cpu-load"] if has_anom else [],
                should_abstain=not has_anom,
            )
            refs.append(
                write_golden_snapshot(
                    store,
                    dataset="smd",
                    snapshot_id=snap_id,
                    incident_id=f"inc-smd-{idx:03d}",
                    t_true_start_ms=_BASE_TS_MS,
                    asset_graph=graph,
                    metrics_meso=meso_rows,
                    metrics_macro_baseline=macro_rows,
                    ground_truth=gt,
                )
            )
        if refs:
            return refs

    # Built-in compact SMD subset: 1 anomaly window + 1 healthy baseline window.
    for cid, is_normal, host_ref, node_id in (
        ("001", False, "asset:srv-smd-1-1", "machine-1-1"),
        ("002", True, "asset:srv-smd-1-2", "machine-1-2"),
    ):
        macro_rows = [
            {
                "ts_ms": _BASE_TS_MS - _DAY_MS + i * 60_000,
                "asset_ref": host_ref,
                "node_id": node_id,
                "metric_name": "cpu_util_pct",
                "value": 30.0 + (0.3 if i % 2 == 0 else -0.3),
                "labels_json": "{}",
            }
            for i in range(20)
        ]
        meso_rows = [
            {
                "ts_ms": _BASE_TS_MS + i * 60_000,
                "asset_ref": host_ref,
                "node_id": node_id,
                "metric_name": "cpu_util_pct",
                "value": (30.0 + (0.25 if i % 2 == 0 else -0.25))
                if is_normal or i < 10
                else 95.0,
                "labels_json": "{}",
            }
            for i in range(20)
        ]
        snap_id = f"snap-smd-{cid}"
        gt = GoldenCaseGroundTruthV1(
            snapshot_id=snap_id,
            is_normal_case=is_normal,
            fault_type="none" if is_normal else "cpu_saturation",
            t_inject_ms=None if is_normal else _BASE_TS_MS + 10 * 60_000,
            root_cause_asset_ref=None if is_normal else host_ref,
            affected_asset_refs=[] if is_normal else [host_ref],
            expected_runbook_ids=[] if is_normal else ["rb-node-high-cpu-load"],
            should_abstain=is_normal,
        )
        refs.append(
            write_golden_snapshot(
                store,
                dataset="smd",
                snapshot_id=snap_id,
                incident_id=f"inc-smd-{cid}",
                t_true_start_ms=_BASE_TS_MS,
                asset_graph=graph,
                metrics_meso=meso_rows,
                metrics_macro_baseline=macro_rows,
                ground_truth=gt,
            )
        )
    return refs
