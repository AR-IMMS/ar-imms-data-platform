"""RCAEval lightweight subset adapter (max ~30-40 microservice fault cases)."""

from __future__ import annotations

import csv
import math
from collections import defaultdict
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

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


def _build_rcaeval_graph(enrichment: dict[str, Any], dataset_key: str = "rcaeval"):
    cfg = enrichment["datasets"][dataset_key]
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
        graph_version=f"{dataset_key}-4edge-v1",
        site_ref=enrichment["default_site"]["ref"],
        room_ref=enrichment["default_room"]["ref"],
        rack_ref=cfg["rack_ref"],
        cooling_ref=cfg["cooling_ref"],
        hosts=sorted(hosts_seen.items()),
        workloads=workloads,
        depends_on=deps,
    )


def _parse_rcaeval_dir_label(dir_name: str) -> tuple[str, str]:
    """Extract ``(service, fault_type)`` from ``re1ob_<svc>_<fault>_<run>`` or ``<svc>_<fault>``."""
    parts = dir_name.split("_")
    if len(parts) >= 4 and (parts[0].startswith("re1") or parts[0].startswith("re2") or parts[0].startswith("re3")):
        return parts[1], parts[2]
    if "_" in dir_name:
        svc, fault = dir_name.split("_", 1)
        return svc, fault
    return dir_name, "cpu"


def _expected_runbook_for_fault(fault_type: str) -> str:
    ft = fault_type.lower()
    if "cpu" in ft:
        return "rb-node-high-cpu-load"
    if "mem" in ft:
        return "rb-container-oom-killed"
    if "disk" in ft:
        return "rb-disk-pressure"
    return "rb-service-latency-error-spike"


def _load_parquet_case(
    pq_path: Path,
    *,
    known_services: set[str],
    step_s: int = 15,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], int]:
    """Read a Hugging Face RCAEval ``metrics.parquet`` and bucket into 15s Macro/Meso rows."""
    tbl = pq.read_table(pq_path)
    cols = tbl.column_names
    if "time" not in cols or tbl.num_rows == 0:
        return [], [], _BASE_TS_MS

    times_raw = tbl["time"].to_pylist()
    times = [float(t) for t in times_raw if t is not None and math.isfinite(float(t))]
    if not times:
        return [], [], _BASE_TS_MS

    inj_path = pq_path.parent / "inject_time.txt"
    if inj_path.exists():
        try:
            inject_s = float(inj_path.read_text(encoding="utf-8").strip())
        except ValueError:
            inject_s = times[len(times) // 2]
    else:
        inject_s = times[len(times) // 2]

    macro_start_s = inject_s - 1800.0
    macro_end_s = inject_s - 120.0
    meso_start_s = inject_s - 120.0
    meso_end_s = inject_s + 600.0

    # Map known <service>_<metric> columns strictly against topology config.
    mapped_cols: list[tuple[str, str, list[Any]]] = []
    for col in cols:
        if col == "time" or "_" not in col:
            continue
        col_svc = col.split("_", 1)[0]
        if col_svc not in known_services:
            continue
        mapped_cols.append((col, col_svc, tbl[col].to_pylist()))

    macro_buckets: dict[tuple[int, str, str], list[float]] = defaultdict(list)
    meso_buckets: dict[tuple[int, str, str], list[float]] = defaultdict(list)

    for row_idx, t_raw in enumerate(times_raw):
        if t_raw is None:
            continue
        t_s = float(t_raw)
        if not math.isfinite(t_s):
            continue
        if macro_start_s <= t_s < macro_end_s:
            target = macro_buckets
        elif meso_start_s <= t_s <= meso_end_s:
            target = meso_buckets
        else:
            continue
        bucket_s = (int(t_s) // step_s) * step_s
        for col, col_svc, values in mapped_cols:
            v_raw = values[row_idx]
            if v_raw is None:
                continue
            try:
                val = float(v_raw)
            except (TypeError, ValueError):
                continue
            if math.isfinite(val):
                target[(bucket_s, col_svc, col)].append(val)

    macro_rows: list[dict[str, Any]] = []
    for (bucket_s, col_svc, col), vals in sorted(macro_buckets.items()):
        macro_rows.append(
            {
                "ts_ms": bucket_s * 1000 - _DAY_MS,
                "asset_ref": f"workload:{col_svc}",
                "node_id": col_svc,
                "metric_name": col,
                "value": sum(vals) / len(vals),
                "labels_json": "{}",
            }
        )

    meso_rows: list[dict[str, Any]] = []
    for (bucket_s, col_svc, col), vals in sorted(meso_buckets.items()):
        meso_rows.append(
            {
                "ts_ms": bucket_s * 1000,
                "asset_ref": f"workload:{col_svc}",
                "node_id": col_svc,
                "metric_name": col,
                "value": sum(vals) / len(vals),
                "labels_json": "{}",
            }
        )
    return meso_rows, macro_rows, int(inject_s * 1000)


_LOG_ERR_TOKENS = ("error", "fatal", "fail", "exception", "timeout", "warn")


def _load_parquet_logs(
    log_path: Path,
    *,
    inject_s: float,
    known_services: set[str],
    max_per_service_phase: int = 60,
) -> list[dict[str, Any]]:
    """Read optional RCAEval ``logs.parquet`` with fair per-service pre/post sampling.

    Applies one common stride per service across both ``pre`` (``[inject-300, inject)``)
    and ``post`` (``[inject, inject+300]``) so chatty background services cannot starve
    other services and the true ``post / pre`` burst ratio is preserved.
    """
    if not log_path.exists():
        return []
    try:
        tbl = pq.read_table(log_path, columns=["timestamp", "container_name", "message"])
    except Exception:
        return []
    if tbl.num_rows == 0:
        return []

    win_start = inject_s - 300.0
    win_end = inject_s + 300.0
    timestamps = tbl["timestamp"].to_pylist()
    containers = tbl["container_name"].to_pylist()
    messages = tbl["message"].to_pylist()

    pre_by_svc: dict[str, list[dict[str, Any]]] = defaultdict(list)
    post_by_svc: dict[str, list[dict[str, Any]]] = defaultdict(list)
    min_seen_s: float | None = None
    max_seen_s: float | None = None

    for ts_raw, svc_raw, msg_raw in zip(timestamps, containers, messages):
        if ts_raw is None or msg_raw is None:
            continue
        ts_val = float(ts_raw)
        if ts_val > 1e11:
            ts_val /= 1000.0
        if not (win_start <= ts_val <= win_end):
            continue
        if min_seen_s is None or ts_val < min_seen_s:
            min_seen_s = ts_val
        if max_seen_s is None or ts_val > max_seen_s:
            max_seen_s = ts_val
        svc = str(svc_raw or "").strip()
        if svc not in known_services:
            continue
        msg = str(msg_raw)
        low = msg.lower()
        if not any(tok in low for tok in _LOG_ERR_TOKENS):
            continue
        entry = {
            "ts_ms": int(ts_val * 1000),
            "asset_ref": f"workload:{svc}",
            "node_id": svc,
            "service": svc,
            "severity": "error",
            "body": msg[:500],
            "trace_id": "",
        }
        if ts_val < inject_s:
            pre_by_svc[svc].append(entry)
        else:
            post_by_svc[svc].append(entry)

    out: list[dict[str, Any]] = []
    all_svcs = sorted(set(pre_by_svc.keys()) | set(post_by_svc.keys()))
    for svc in all_svcs:
        pre_list = pre_by_svc.get(svc, [])
        post_list = post_by_svc.get(svc, [])
        # Common stride preserves exact post/pre rate ratio for each service.
        stride = max(1, max(len(pre_list), len(post_list)) // max(1, max_per_service_phase))
        out.extend(pre_list[::stride])
        out.extend(post_list[::stride])

    if out and min_seen_s is not None and max_seen_s is not None:
        # Lightweight horizon anchors so pre-fault span is preserved even for brand-new templates.
        out.append(
            {
                "ts_ms": int(min_seen_s * 1000),
                "asset_ref": "system:log-horizon",
                "node_id": "log-horizon",
                "service": "log-horizon",
                "severity": "info",
                "body": "horizon start anchor",
                "trace_id": "",
            }
        )
        out.append(
            {
                "ts_ms": int(max_seen_s * 1000),
                "asset_ref": "system:log-horizon",
                "node_id": "log-horizon",
                "service": "log-horizon",
                "severity": "info",
                "body": "horizon end anchor",
                "trace_id": "",
            }
        )
    out.sort(key=lambda r: r["ts_ms"])
    return out


def _load_parquet_traces(
    trace_path: Path,
    *,
    inject_s: float,
    known_services: set[str],
    max_per_service_phase: int = 120,
) -> list[dict[str, Any]]:
    """Read optional RCAEval ``traces.parquet`` computing exact ``self_duration_ms`` before sampling."""
    if not trace_path.exists():
        return []
    wanted_cols = [
        "traceID",
        "spanID",
        "parentSpanID",
        "serviceName",
        "startTimeMillis",
        "duration",
        "statusCode",
    ]
    try:
        tbl = pq.read_table(trace_path, columns=wanted_cols)
    except Exception:
        return []
    if tbl.num_rows == 0:
        return []

    win_start_ms = (inject_s - 300.0) * 1000.0
    win_end_ms = (inject_s + 300.0) * 1000.0
    inject_ms = inject_s * 1000.0

    tids = tbl["traceID"].to_pylist()
    sids = tbl["spanID"].to_pylist()
    pids = tbl["parentSpanID"].to_pylist()
    svcs = tbl["serviceName"].to_pylist()
    starts = tbl["startTimeMillis"].to_pylist()
    durs = tbl["duration"].to_pylist()
    codes = tbl["statusCode"].to_pylist()

    # Pass 1: accumulate direct child inclusive durations (in ms; RCAEval duration is microseconds).
    child_sum_ms: dict[tuple[str, str], float] = defaultdict(float)
    in_window: list[tuple[str, str, str, str, int, float, Any]] = []
    for tid_r, sid_r, pid_r, svc_r, ts_r, dur_r, code_r in zip(tids, sids, pids, svcs, starts, durs, codes):
        if ts_r is None or dur_r is None:
            continue
        ts_ms = float(ts_r)
        if not (win_start_ms <= ts_ms <= win_end_ms):
            continue
        dur_ms = max(0.0, float(dur_r) / 1000.0)
        tid = str(tid_r or "")
        sid = str(sid_r or "")
        pid = str(pid_r or "")
        svc = str(svc_r or "").strip()
        if tid and pid:
            child_sum_ms[(tid, pid)] += dur_ms
        if svc in known_services:
            in_window.append((tid, sid, pid, svc, int(ts_ms), dur_ms, code_r))

    if not in_window:
        return []

    # Pass 2: compute exact self_duration_ms and bucket by (svc, pre/post).
    pre_by_svc: dict[str, list[dict[str, Any]]] = defaultdict(list)
    post_by_svc: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for tid, sid, pid, svc, ts_ms, dur_ms, code_r in in_window:
        c_sum = child_sum_ms.get((tid, sid), 0.0) if (tid and sid) else 0.0
        self_ms = max(0.0, dur_ms - c_sum)
        code_str = str(code_r).strip().upper() if code_r is not None else ""
        is_err = code_str not in {"", "0", "OK", "NONE", "STATUS_CODE_OK"}
        row = {
            "trace_id": tid,
            "span_id": sid,
            "parent_span_id": pid,
            "asset_ref": f"workload:{svc}",
            "service": svc,
            "start_ts_ms": ts_ms,
            "duration_ms": round(dur_ms, 3),
            "self_duration_ms": round(self_ms, 3),
            "status_code": "STATUS_CODE_ERROR" if is_err else "STATUS_CODE_OK",
            "http_status": 500 if is_err else 200,
        }
        if ts_ms < inject_ms:
            pre_by_svc[svc].append(row)
        else:
            post_by_svc[svc].append(row)

    out: list[dict[str, Any]] = []
    for svc in sorted(set(pre_by_svc.keys()) | set(post_by_svc.keys())):
        pre_list = pre_by_svc.get(svc, [])
        post_list = post_by_svc.get(svc, [])
        stride = max(1, max(len(pre_list), len(post_list)) // max(1, max_per_service_phase))
        out.extend(pre_list[::stride])
        out.extend(post_list[::stride])
    out.sort(key=lambda r: r["start_ts_ms"])
    return out


def _dataset_key_for_case(case_name: str, enrichment: dict[str, Any]) -> str:
    prefix = case_name.split("_", 1)[0].lower()
    if prefix.endswith("ss") and "rcaeval_sockshop" in enrichment["datasets"]:
        return "rcaeval_sockshop"
    return "rcaeval"


def load_rcaeval_subset(
    store: Store,
    root_dir: Path | None = None,
    *,
    max_cases: int = 500,
    enrichment_path: Path | None = None,
) -> list[GoldenCaseRef]:
    """Ingest up to ``max_cases`` RCAEval Parquet or CSV fault directories into golden snapshots.

    When ``root_dir`` is omitted or missing, builds a compact representative 3-case
    subset fixture so offline CI and smoke tests stay deterministic and zero-download.
    """
    enrichment = load_topology_enrichment(enrichment_path)
    graphs: dict[str, Any] = {}
    services_by_key: dict[str, set[str]] = {}
    refs: list[GoldenCaseRef] = []

    if root_dir is not None and root_dir.exists():
        pq_paths = sorted(root_dir.rglob("metrics.parquet"))[: max(1, max_cases)]
        for idx, pq_path in enumerate(pq_paths, start=1):
            case_name = pq_path.parent.name
            ds_key = _dataset_key_for_case(case_name, enrichment)
            if ds_key not in graphs:
                graphs[ds_key] = _build_rcaeval_graph(enrichment, dataset_key=ds_key)
                services_by_key[ds_key] = set(enrichment["datasets"][ds_key]["services"].keys())
            known_services = services_by_key[ds_key]
            svc_name, fault_type = _parse_rcaeval_dir_label(case_name)
            meso_rows, macro_rows, inject_ms = _load_parquet_case(
                pq_path, known_services=known_services
            )
            if not meso_rows:
                continue
            logs_micro = _load_parquet_logs(
                pq_path.parent / "logs.parquet",
                inject_s=inject_ms / 1000.0,
                known_services=known_services,
            )
            traces_micro = _load_parquet_traces(
                pq_path.parent / "traces.parquet",
                inject_s=inject_ms / 1000.0,
                known_services=known_services,
            )
            missing: list[str] = []
            if not logs_micro:
                missing.append("logs")
            if not traces_micro:
                missing.append("traces")
            t_start = inject_ms - 120_000
            snap_id = f"snap-rcaeval-{idx:03d}"
            gt = GoldenCaseGroundTruthV1(
                snapshot_id=snap_id,
                is_normal_case=False,
                fault_type=fault_type,
                t_inject_ms=inject_ms,
                root_cause_asset_ref=f"workload:{svc_name}",
                affected_asset_refs=[f"workload:{svc_name}"],
                expected_runbook_ids=[_expected_runbook_for_fault(fault_type)],
            )
            refs.append(
                write_golden_snapshot(
                    store,
                    dataset="rcaeval",
                    snapshot_id=snap_id,
                    incident_id=f"inc-rcaeval-{idx:03d}",
                    t_true_start_ms=t_start,
                    asset_graph=graphs[ds_key],
                    metrics_meso=meso_rows,
                    metrics_macro_baseline=macro_rows,
                    logs_micro=logs_micro,
                    traces_micro=traces_micro,
                    ground_truth=gt,
                    missing_sources=missing,
                )
            )
        if refs:
            return refs

        graph = _build_rcaeval_graph(enrichment, dataset_key="rcaeval")
        case_dirs = sorted(p for p in root_dir.rglob("data.csv"))[: max(1, max_cases)]
        for idx, csv_path in enumerate(case_dirs, start=1):
            case_dir = csv_path.parent
            fault_label = case_dir.parent.name
            svc_name, fault_type = _parse_rcaeval_dir_label(fault_label)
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
    graph = _build_rcaeval_graph(enrichment, dataset_key="rcaeval")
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
