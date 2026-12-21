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
        case_idx = 0
        for machine_idx, tf in enumerate(test_files, start=1):
            machine_id = tf.stem
            host_ref = str(machines.get(machine_id, {}).get("host_ref", f"asset:srv-smd-{machine_idx}"))
            train_file = root_dir / "train" / tf.name
            label_file = root_dir / "test_label" / tf.name
            train_lines = [
                ln for ln in (train_file.read_text(encoding="utf-8").splitlines()[:max_rows] if train_file.exists() else [])
                if ln.strip()
            ]
            test_lines = [ln for ln in tf.read_text(encoding="utf-8").splitlines()[:max_rows] if ln.strip()]
            if not test_lines:
                continue
            labels = (
                [int(x.strip()) for x in label_file.read_text(encoding="utf-8").splitlines()[: len(test_lines)] if x.strip()]
                if label_file.exists()
                else [0] * len(test_lines)
            )
            labels = (labels + [0] * len(test_lines))[: len(test_lines)]

            first_cols = test_lines[0].split(",")
            n_cols = len(first_cols)
            # Uniform, label-agnostic stride across telemetry vector (never selected by ground truth).
            dims = list(range(0, n_cols, 3)) if n_cols >= 12 else list(range(n_cols))

            def _build_macro(source_lines: list[str]) -> list[dict[str, Any]]:
                if not source_lines:
                    return []
                stride = max(1, len(source_lines) // 240)
                sampled = source_lines[::stride][:240]
                rows: list[dict[str, Any]] = []
                for i, line in enumerate(sampled):
                    parts = line.split(",")
                    for d in dims:
                        if d < len(parts):
                            rows.append(
                                {
                                    "ts_ms": _BASE_TS_MS - _DAY_MS + i * 60_000,
                                    "asset_ref": host_ref,
                                    "node_id": machine_id,
                                    "metric_name": f"smd_dim_{d}",
                                    "value": float(parts[d]),
                                    "labels_json": "{}",
                                }
                            )
                return rows

            def _build_meso(start_idx: int, end_idx: int) -> list[dict[str, Any]]:
                rows: list[dict[str, Any]] = []
                for pos, line in enumerate(test_lines[start_idx:end_idx]):
                    parts = line.split(",")
                    for d in dims:
                        if d < len(parts):
                            rows.append(
                                {
                                    "ts_ms": _BASE_TS_MS + pos * 60_000,
                                    "asset_ref": host_ref,
                                    "node_id": machine_id,
                                    "metric_name": f"smd_dim_{d}",
                                    "value": float(parts[d]),
                                    "labels_json": "{}",
                                }
                            )
                return rows

            if len(test_lines) >= 2880:
                # Real multi-day SMD: use rolling prior-24h baseline (matches LGTM production semantics)
                # and emit up to 4 non-overlapping clean normal windows per machine for objective FPR.
                emitted_norm = 0
                for day in range(1, 6):
                    win_s = day * 1440
                    win_e = win_s + 120
                    base_s = (day - 1) * 1440
                    base_e = win_s
                    if win_e > len(test_lines):
                        break
                    if any(labels[win_s:win_e]) or any(labels[base_s:base_e]):
                        continue
                    case_idx += 1
                    snap_id = f"snap-smd-{case_idx:03d}"
                    gt = GoldenCaseGroundTruthV1(
                        snapshot_id=snap_id,
                        is_normal_case=True,
                        fault_type="none",
                        t_inject_ms=None,
                        root_cause_asset_ref=None,
                        affected_asset_refs=[],
                        expected_runbook_ids=[],
                        should_abstain=True,
                    )
                    refs.append(
                        write_golden_snapshot(
                            store,
                            dataset="smd",
                            snapshot_id=snap_id,
                            incident_id=f"inc-smd-{case_idx:03d}",
                            t_true_start_ms=_BASE_TS_MS,
                            asset_graph=graph,
                            metrics_meso=_build_meso(win_s, win_e),
                            metrics_macro_baseline=_build_macro(test_lines[base_s:base_e]),
                            ground_truth=gt,
                        )
                    )
                    emitted_norm += 1
                    if emitted_norm >= 4:
                        break
            else:
                # Short fixture: preserve full-train Macro baseline + leading normal slice.
                norm_end = min(120, len(test_lines))
                if not any(labels[:norm_end]):
                    case_idx += 1
                    snap_id = f"snap-smd-{case_idx:03d}"
                    gt = GoldenCaseGroundTruthV1(
                        snapshot_id=snap_id,
                        is_normal_case=True,
                        fault_type="none",
                        t_inject_ms=None,
                        root_cause_asset_ref=None,
                        affected_asset_refs=[],
                        expected_runbook_ids=[],
                        should_abstain=True,
                    )
                    refs.append(
                        write_golden_snapshot(
                            store,
                            dataset="smd",
                            snapshot_id=snap_id,
                            incident_id=f"inc-smd-{case_idx:03d}",
                            t_true_start_ms=_BASE_TS_MS,
                            asset_graph=graph,
                            metrics_meso=_build_meso(0, norm_end),
                            metrics_macro_baseline=_build_macro(train_lines),
                            ground_truth=gt,
                        )
                    )

            # Emit real anomaly window anchored on the first labeled segment (like RCAEval inject_time).
            if any(labels):
                a0 = labels.index(1)
                win_start = max(0, a0 - 30)
                win_end = min(len(test_lines), a0 + 90)
                macro_src = (
                    test_lines[win_start - 1440 : win_start]
                    if win_start >= 1440 and len(test_lines) >= 2880
                    else train_lines
                )
                case_idx += 1
                snap_id = f"snap-smd-{case_idx:03d}"
                gt = GoldenCaseGroundTruthV1(
                    snapshot_id=snap_id,
                    is_normal_case=False,
                    fault_type="smd_anomaly",
                    t_inject_ms=_BASE_TS_MS + (a0 - win_start) * 60_000,
                    root_cause_asset_ref=host_ref,
                    affected_asset_refs=[host_ref],
                    expected_runbook_ids=["rb-node-high-cpu-load"],
                    should_abstain=False,
                )
                refs.append(
                    write_golden_snapshot(
                        store,
                        dataset="smd",
                        snapshot_id=snap_id,
                        incident_id=f"inc-smd-{case_idx:03d}",
                        t_true_start_ms=_BASE_TS_MS,
                        asset_graph=graph,
                        metrics_meso=_build_meso(win_start, win_end),
                        metrics_macro_baseline=_build_macro(macro_src),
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
