from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pyarrow as pa

from arimms_dp.config import Bundle, canonical_json
from arimms_dp.io.layout import ExperimentKey, normalized_dir
from arimms_dp.io.manifest import Manifest, write_manifest
from arimms_dp.io.parquet_io import write_parquet_atomic
from arimms_dp.io.store import ArtifactRef, Store

SCHEMA_VERSION = "1.0"
STEP_MS = 15_000
BASE_TS_MS = int(datetime(2026, 12, 12, 0, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)


@dataclass(frozen=True)
class SynthSpec:
    scenario_id: str
    variant: str
    repeat: int
    fault_type: str
    status: str
    root_cause_entity: str
    affected_entities: list[str]
    target_hosts: list[str]
    offset_idx: int


def _default_specs() -> list[SynthSpec]:
    return [
        SynthSpec(
            scenario_id="SCN-00",
            variant="default",
            repeat=0,
            fault_type="none",
            status="completed",
            root_cause_entity="",
            affected_entities=[],
            target_hosts=["win-ws01", "ubuntu-vm"],
            offset_idx=0,
        ),
        SynthSpec(
            scenario_id="SCN-01",
            variant="container-throttle",
            repeat=0,
            fault_type="container_cpu_throttle",
            status="completed",
            root_cause_entity="container:ubuntu-vm:edge-worker",
            affected_entities=["container:ubuntu-vm:edge-gateway"],
            target_hosts=["ubuntu-vm"],
            offset_idx=1,
        ),
        SynthSpec(
            scenario_id="SCN-02",
            variant="default",
            repeat=0,
            fault_type="worker_memory_leak",
            status="completed",
            root_cause_entity="container:ubuntu-vm:edge-worker",
            affected_entities=["container:ubuntu-vm:edge-gateway"],
            target_hosts=["ubuntu-vm"],
            offset_idx=2,
        ),
        SynthSpec(
            scenario_id="SCN-04",
            variant="default",
            repeat=0,
            fault_type="network_degradation",
            status="completed",
            root_cause_entity="container:ubuntu-vm:edge-worker",
            affected_entities=["container:ubuntu-vm:edge-gateway"],
            target_hosts=["ubuntu-vm"],
            offset_idx=3,
        ),
        SynthSpec(
            scenario_id="SCN-05",
            variant="default",
            repeat=0,
            fault_type="host_thermal_load",
            status="completed",
            root_cause_entity="host:win-ws01",
            affected_entities=["container:win-ws01:edge-worker"],
            target_hosts=["win-ws01"],
            offset_idx=4,
        ),
        SynthSpec(
            scenario_id="SCN-05",
            variant="default",
            repeat=1,
            fault_type="host_thermal_load",
            status="effect_not_verified",
            root_cause_entity="host:win-ws01",
            affected_entities=[],
            target_hosts=["win-ws01"],
            offset_idx=5,
        ),
        SynthSpec(
            scenario_id="SCN-05",
            variant="aborted",
            repeat=0,
            fault_type="host_thermal_load",
            status="aborted",
            root_cause_entity="host:win-ws01",
            affected_entities=[],
            target_hosts=["win-ws01"],
            offset_idx=6,
        ),
    ]


def _series_hash(labels: dict[str, str]) -> str:
    return hashlib.sha256(canonical_json(labels)).hexdigest()[:16]


def generate_synthetic_run(
    store: Store,
    bundle: Bundle,
    run_id: str = "run-synth-01",
    seed: int = 42,
) -> list[ExperimentKey]:
    """Generate a deterministic multi-host synthetic L1 dataset covering heterogeneous hardware,
    injected scrape gaps, OOM restarts, Drain3 log variations, cascading faults, and status variants.
    """
    rng = np.random.default_rng(seed)
    specs = _default_specs()
    exps: list[ExperimentKey] = []

    # 18 buckets per experiment = 4.5 min (baseline 60s, fault 90s, recovery 60s, +15s before/after pad).
    n_buckets = 18

    for sp in specs:
        exp = ExperimentKey(
            run_id=run_id,
            scenario=sp.scenario_id,
            variant=sp.variant,
            repeat=sp.repeat,
        )
        exps.append(exp)
        exp_start = BASE_TS_MS + sp.offset_idx * 300_000  # 5m apart
        grid = [exp_start + i * STEP_MS for i in range(n_buckets)]

        b_start = grid[1]
        b_end = grid[5]
        f_start = grid[5]
        f_end = grid[11]
        r_start = grid[11]
        r_end = grid[15]

        injected_ms = f_start if sp.fault_type != "none" else 0
        verified_ms = f_start + 15_000 if (sp.fault_type != "none" and sp.status == "completed") else 0
        reverted_ms = f_end if sp.fault_type != "none" else 0

        # Topology entities: heterogeneous win-ws01 (thermal-capable) + ubuntu-vm (no thermal)
        topo_entities_rows = [
            {
                "run_id": run_id,
                "experiment_key": str(exp),
                "entity_id": "host:ubuntu-vm",
                "kind": "host",
                "host": "ubuntu-vm",
                "service": "",
                "container": "",
                "os": "linux",
                "tags_json": json.dumps(["edge", "vm"]),
                "source": "synth",
                "schema_version": SCHEMA_VERSION,
            },
            {
                "run_id": run_id,
                "experiment_key": str(exp),
                "entity_id": "host:win-ws01",
                "kind": "host",
                "host": "win-ws01",
                "service": "",
                "container": "",
                "os": "windows",
                "tags_json": json.dumps(["physical", "thermal-capable"]),
                "source": "synth",
                "schema_version": SCHEMA_VERSION,
            },
            {
                "run_id": run_id,
                "experiment_key": str(exp),
                "entity_id": "container:ubuntu-vm:edge-gateway",
                "kind": "container",
                "host": "ubuntu-vm",
                "service": "edge-gateway",
                "container": "edge-gateway",
                "os": "linux",
                "tags_json": json.dumps(["app:edge-probe", "role:gateway"]),
                "source": "synth",
                "schema_version": SCHEMA_VERSION,
            },
            {
                "run_id": run_id,
                "experiment_key": str(exp),
                "entity_id": "container:ubuntu-vm:edge-worker",
                "kind": "container",
                "host": "ubuntu-vm",
                "service": "edge-worker",
                "container": "edge-worker",
                "os": "linux",
                "tags_json": json.dumps(["app:edge-probe", "role:worker"]),
                "source": "synth",
                "schema_version": SCHEMA_VERSION,
            },
            {
                "run_id": run_id,
                "experiment_key": str(exp),
                "entity_id": "service:edge-gateway",
                "kind": "service",
                "host": "ubuntu-vm",
                "service": "edge-gateway",
                "container": "",
                "os": "linux",
                "tags_json": "[]",
                "source": "synth",
                "schema_version": SCHEMA_VERSION,
            },
            {
                "run_id": run_id,
                "experiment_key": str(exp),
                "entity_id": "service:edge-worker",
                "kind": "service",
                "host": "ubuntu-vm",
                "service": "edge-worker",
                "container": "",
                "os": "linux",
                "tags_json": "[]",
                "source": "synth",
                "schema_version": SCHEMA_VERSION,
            },
        ]

        topo_edges_rows = [
            {
                "run_id": run_id,
                "experiment_key": str(exp),
                "src_entity_id": "container:ubuntu-vm:edge-gateway",
                "dst_entity_id": "host:ubuntu-vm",
                "kind": "runs_on",
                "weight": 1.0,
                "evidence": "inventory",
                "schema_version": SCHEMA_VERSION,
            },
            {
                "run_id": run_id,
                "experiment_key": str(exp),
                "src_entity_id": "container:ubuntu-vm:edge-worker",
                "dst_entity_id": "host:ubuntu-vm",
                "kind": "runs_on",
                "weight": 1.0,
                "evidence": "inventory",
                "schema_version": SCHEMA_VERSION,
            },
            {
                "run_id": run_id,
                "experiment_key": str(exp),
                "src_entity_id": "service:edge-gateway",
                "dst_entity_id": "service:edge-worker",
                "kind": "calls",
                "weight": 12.0,
                "evidence": "spans",
                "schema_version": SCHEMA_VERSION,
            },
        ]

        metric_rows: list[dict[str, Any]] = []
        log_rows: list[dict[str, Any]] = []
        span_rows: list[dict[str, Any]] = []

        for idx, ts_ms in enumerate(grid):
            in_fault = f_start <= ts_ms < f_end and sp.status == "completed"

            # --- Host metrics (win-ws01 + ubuntu-vm) ---
            for host_name, os_name in [("win-ws01", "windows"), ("ubuntu-vm", "linux")]:
                # Deliberate 1-bucket scrape gap in SCN-01 at bucket idx=8 for win-ws01 CPU.
                skip_cpu = sp.scenario_id == "SCN-01" and host_name == "win-ws01" and idx == 8
                if not skip_cpu:
                    cpu_val = 0.20 + float(rng.normal(0.0, 0.015))
                    if sp.scenario_id == "SCN-05" and host_name == "win-ws01" and in_fault:
                        cpu_val = 0.88 + float(rng.normal(0.0, 0.02))
                    metric_rows.append(
                        _metric_row(
                            ts_ms, run_id, exp, f"host:{host_name}", "host",
                            host_name, "", "", "host.cpu.utilization",
                            max(0.0, min(1.0, cpu_val)),
                            {"host_name": host_name, "os_type": os_name},
                        )
                    )

                mem_val = 0.42 + float(rng.normal(0.0, 0.01))
                metric_rows.append(
                    _metric_row(
                        ts_ms, run_id, exp, f"host:{host_name}", "host",
                        host_name, "", "", "host.memory.utilization",
                        max(0.0, min(1.0, mem_val)),
                        {"host_name": host_name, "os_type": os_name},
                    )
                )
                metric_rows.append(
                    _metric_row(
                        ts_ms, run_id, exp, f"host:{host_name}", "host",
                        host_name, "", "", "host.disk.io_bytes_per_sec",
                        102400.0 + float(rng.normal(0.0, 1200.0)),
                        {"host_name": host_name, "direction": "write"},
                    )
                )
                metric_rows.append(
                    _metric_row(
                        ts_ms, run_id, exp, f"host:{host_name}", "host",
                        host_name, "", "", "host.network.io_bytes_per_sec",
                        204800.0 + float(rng.normal(0.0, 2000.0)),
                        {"host_name": host_name, "direction": "receive"},
                    )
                )

                # Hardware thermal/fan/power emitted ONLY on win-ws01 (ubuntu-vm is Linux VM without sensors).
                if host_name == "win-ws01":
                    temp = 57.5 + float(rng.normal(0.0, 0.4))
                    fan = 1800.0 + float(rng.normal(0.0, 25.0))
                    power = 65.0 + float(rng.normal(0.0, 1.5))
                    if sp.scenario_id == "SCN-05" and sp.status == "completed" and in_fault:
                        temp += 18.0
                        fan += 1400.0
                        power += 55.0
                    metric_rows.append(
                        _metric_row(ts_ms, run_id, exp, "host:win-ws01", "host", "win-ws01", "", "", "host.thermal.max_temp_c", temp, {"host_name": "win-ws01"})
                    )
                    metric_rows.append(
                        _metric_row(ts_ms, run_id, exp, "host:win-ws01", "host", "win-ws01", "", "", "host.hardware.fan_rpm", fan, {"host_name": "win-ws01"})
                    )
                    metric_rows.append(
                        _metric_row(ts_ms, run_id, exp, "host:win-ws01", "host", "win-ws01", "", "", "host.hardware.power_watt", power, {"host_name": "win-ws01"})
                    )

            # --- Container metrics (edge-worker, edge-gateway on ubuntu-vm) ---
            # SCN-02 OOMKill restart creates a 2-bucket scrape gap at idx 9 and 10 on edge-worker!
            worker_oom_gap = sp.scenario_id == "SCN-02" and idx in (9, 10)
            if not worker_oom_gap:
                w_cpu = 0.25 + float(rng.normal(0.0, 0.02))
                w_mem = 0.35 + float(rng.normal(0.0, 0.01))
                w_rss = 128_000_000.0
                if sp.scenario_id == "SCN-01" and in_fault:
                    w_cpu = 0.96 + float(rng.normal(0.0, 0.01))
                if sp.scenario_id == "SCN-02" and in_fault:
                    w_mem = 0.92 if idx < 9 else 0.30
                    w_rss = 58_000_000.0 if idx < 9 else 24_000_000.0
                for mid, val in [
                    ("container.cpu.utilization", max(0.0, min(1.0, w_cpu))),
                    ("container.memory.utilization", max(0.0, min(1.0, w_mem))),
                    ("container.memory.rss_bytes", w_rss),
                ]:
                    metric_rows.append(
                        _metric_row(
                            ts_ms, run_id, exp, "container:ubuntu-vm:edge-worker", "container",
                            "ubuntu-vm", "edge-worker", "edge-worker", mid, val,
                            {"host_name": "ubuntu-vm", "container_name": "edge-worker"},
                        )
                    )

            g_cpu = 0.14 + float(rng.normal(0.0, 0.01))
            if sp.scenario_id == "SCN-01" and in_fault:
                g_cpu = 0.28 + float(rng.normal(0.0, 0.015))
            for mid, val in [
                ("container.cpu.utilization", max(0.0, min(1.0, g_cpu))),
                ("container.memory.utilization", 0.25 + float(rng.normal(0.0, 0.01))),
                ("container.memory.rss_bytes", 96_000_000.0),
            ]:
                metric_rows.append(
                    _metric_row(
                        ts_ms, run_id, exp, "container:ubuntu-vm:edge-gateway", "container",
                        "ubuntu-vm", "edge-gateway", "edge-gateway", mid, val,
                        {"host_name": "ubuntu-vm", "container_name": "edge-gateway"},
                    )
                )

            # --- Service RED metrics + Spans + Logs ---
            for svc in ["edge-worker", "edge-gateway"]:
                rps = 5.0 + float(rng.normal(0.0, 0.3))
                err_rate = 0.01
                lat_p95 = 28.0 if svc == "edge-worker" else 36.0
                if in_fault and sp.scenario_id in {"SCN-01", "SCN-02", "SCN-04"}:
                    err_rate = 0.22 if sp.scenario_id in {"SCN-02", "SCN-04"} else 0.04
                    lat_p95 = 240.0 if svc == "edge-worker" else 285.0

                for mid, val in [
                    ("service.red.rps", max(0.1, rps)),
                    ("service.red.error_rate", max(0.0, min(1.0, err_rate))),
                    ("service.red.latency_p95_ms", lat_p95 + float(rng.normal(0.0, 2.0))),
                ]:
                    metric_rows.append(
                        _metric_row(
                            ts_ms, run_id, exp, f"service:{svc}", "service",
                            "ubuntu-vm", svc, "", mid, val,
                            {"service": svc, "host_name": "ubuntu-vm"},
                        )
                    )

                # 2 spans per bucket per service so DuckDB span_red matches exact grid.
                for s_i in range(2):
                    trace_id = f"tr-{sp.scenario_id}-{idx:02d}-{s_i}"
                    is_err = err_rate > 0.1 and s_i == 1
                    dur = lat_p95 + (15.0 if is_err else -5.0)
                    span_rows.append({
                        "trace_id": trace_id,
                        "span_id": f"{svc[:2]}-{idx:02d}-{s_i}",
                        "parent_span_id": f"ed-{idx:02d}-{s_i}" if svc == "edge-worker" else "",
                        "run_id": run_id,
                        "experiment_key": str(exp),
                        "service": svc,
                        "peer_service": "edge-worker" if svc == "edge-gateway" else "",
                        "name": "POST /work" if svc == "edge-worker" else "GET /api/ping",
                        "kind": "SPAN_KIND_SERVER",
                        "start_ts_ms": ts_ms + s_i * 500,
                        "end_ts_ms": ts_ms + s_i * 500 + int(dur),
                        "duration_ms": float(max(1.0, dur)),
                        "status_code": "STATUS_CODE_ERROR" if is_err else "STATUS_CODE_OK",
                        "http_status": 502 if is_err else 200,
                        "entity_id": f"service:{svc}",
                        "attributes_json": "{}",
                        "schema_version": SCHEMA_VERSION,
                    })

            # Logs with dynamic IPs/ports/durations/IDs so Drain3 templates stay invariant!
            req_id = 1000 + idx * 17 + sp.offset_idx
            log_rows.append({
                "ts_ms": ts_ms + 200,
                "run_id": run_id,
                "experiment_key": str(exp),
                "entity_id": "service:edge-worker",
                "service": "edge-worker",
                "host": "ubuntu-vm",
                "severity": "info",
                "body": json.dumps({
                    "level": "info",
                    "msg": f"processed job {req_id} in {24 + idx} ms from 10.0.0.{10 + idx}",
                    "trace_id": f"tr-{sp.scenario_id}-{idx:02d}-0",
                    "span_id": f"ed-{idx:02d}-0",
                }),
                "trace_id": f"tr-{sp.scenario_id}-{idx:02d}-0",
                "span_id": f"ed-{idx:02d}-0",
                "attributes_json": "{}",
                "schema_version": SCHEMA_VERSION,
            })
            if in_fault and sp.scenario_id in {"SCN-02", "SCN-04"}:
                log_rows.append({
                    "ts_ms": ts_ms + 700,
                    "run_id": run_id,
                    "experiment_key": str(exp),
                    "entity_id": "service:edge-gateway",
                    "service": "edge-gateway",
                    "host": "ubuntu-vm",
                    "severity": "error",
                    "body": json.dumps({
                        "level": "error",
                        "msg": f"upstream timeout after {250 + idx * 3} ms calling 172.18.0.{5 + idx}:8080 job {req_id}",
                        "trace_id": f"tr-{sp.scenario_id}-{idx:02d}-1",
                        "span_id": f"ed-{idx:02d}-1",
                    }),
                    "trace_id": f"tr-{sp.scenario_id}-{idx:02d}-1",
                    "span_id": f"ed-{idx:02d}-1",
                    "attributes_json": "{}",
                    "schema_version": SCHEMA_VERSION,
                })

        gt_rows = [{
            "run_id": run_id,
            "experiment_key": str(exp),
            "scenario_id": sp.scenario_id,
            "variant": sp.variant,
            "repeat_index": sp.repeat,
            "mode": "fast-demo",
            "seed": seed,
            "fault_type": sp.fault_type,
            "status": sp.status,
            "requested_at_ms": f_start - 1000 if sp.fault_type != "none" else b_start,
            "injected_at_ms": injected_ms,
            "effect_verified_at_ms": verified_ms,
            "reverted_at_ms": reverted_ms,
            "baseline_start_ms": b_start,
            "baseline_end_ms": b_end,
            "fault_start_ms": f_start if sp.fault_type != "none" else 0,
            "fault_end_ms": f_end if sp.fault_type != "none" else 0,
            "recovery_start_ms": r_start,
            "recovery_end_ms": r_end,
            "root_cause_entity_id": sp.root_cause_entity,
            "affected_entity_ids_json": json.dumps(sp.affected_entities),
            "expected_symptoms_json": json.dumps([]),
            "remediable_by_json": json.dumps([]),
            "target_hosts_json": json.dumps(sp.target_hosts),
            "schema_version": SCHEMA_VERSION,
        }]

        fw_rows = []
        if sp.fault_type != "none":
            fw_rows.append({
                "run_id": run_id,
                "experiment_key": str(exp),
                "fault_id": "f0",
                "fault_type": sp.fault_type,
                "target_hosts_json": json.dumps(sp.target_hosts),
                "requested_at_ms": f_start - 1000,
                "injected_at_ms": injected_ms,
                "effect_verified_at_ms": verified_ms,
                "reverted_at_ms": reverted_ms,
                "status": sp.status,
                "schema_version": SCHEMA_VERSION,
            })

        gte_rows = []
        if sp.root_cause_entity:
            gte_rows.append({
                "run_id": run_id,
                "experiment_key": str(exp),
                "role": "root_cause",
                "entity_id": sp.root_cause_entity,
                "kind": sp.root_cause_entity.split(":")[0],
                "service": sp.root_cause_entity.split(":")[-1] if ":" in sp.root_cause_entity else "",
                "host": sp.target_hosts[0] if sp.target_hosts else "",
                "name": sp.root_cause_entity.split(":")[-1],
                "container_id": "",
                "schema_version": SCHEMA_VERSION,
            })
        for ae in sp.affected_entities:
            gte_rows.append({
                "run_id": run_id,
                "experiment_key": str(exp),
                "role": "affected",
                "entity_id": ae,
                "kind": ae.split(":")[0],
                "service": ae.split(":")[-1],
                "host": sp.target_hosts[0] if sp.target_hosts else "",
                "name": ae.split(":")[-1],
                "container_id": "",
                "schema_version": SCHEMA_VERSION,
            })

        _write_l1_partition(store, bundle, exp, metric_rows, log_rows, span_rows, gt_rows, fw_rows, gte_rows, topo_entities_rows, topo_edges_rows)

    return exps


def _metric_row(
    ts_ms: int,
    run_id: str,
    exp: ExperimentKey,
    entity_id: str,
    entity_kind: str,
    host: str,
    service: str,
    container: str,
    metric_id: str,
    value: float,
    labels: dict[str, str],
) -> dict[str, Any]:
    return {
        "ts_ms": ts_ms,
        "run_id": run_id,
        "experiment_key": str(exp),
        "entity_id": entity_id,
        "entity_kind": entity_kind,
        "host": host,
        "service": service,
        "container": container,
        "metric_id": metric_id,
        "value": float(value),
        "source_series_hash": _series_hash(labels),
        "labels_json": canonical_json(labels).decode("utf-8"),
        "schema_version": SCHEMA_VERSION,
    }


def _write_l1_partition(
    store: Store,
    bundle: Bundle,
    exp: ExperimentKey,
    metric_rows: list[dict[str, Any]],
    log_rows: list[dict[str, Any]],
    span_rows: list[dict[str, Any]],
    gt_rows: list[dict[str, Any]],
    fw_rows: list[dict[str, Any]],
    gte_rows: list[dict[str, Any]],
    topo_entities_rows: list[dict[str, Any]],
    topo_edges_rows: list[dict[str, Any]],
) -> None:
    def_hashes = {"bundle": bundle.bundle_hash}

    metric_rows_sorted = sorted(
        metric_rows,
        key=lambda r: (r["ts_ms"], r["entity_id"], r["metric_id"], r["source_series_hash"]),
    )
    _commit_table(
        store, "metrics", "metrics", exp, def_hashes,
        pa.Table.from_pylist(metric_rows_sorted, schema=_METRICS_SCHEMA),
    )

    log_rows_sorted = sorted(
        log_rows,
        key=lambda r: (r["ts_ms"], r["entity_id"], r["trace_id"], r["body"]),
    )
    _commit_table(
        store, "logs", "logs", exp, def_hashes,
        pa.Table.from_pylist(log_rows_sorted, schema=_LOGS_SCHEMA),
    )

    span_rows_sorted = sorted(
        span_rows,
        key=lambda r: (r["start_ts_ms"], r["trace_id"], r["span_id"]),
    )
    _commit_table(
        store, "spans", "spans", exp, def_hashes,
        pa.Table.from_pylist(span_rows_sorted, schema=_SPANS_SCHEMA),
    )

    # Chaos tables + topology committed under chaos subtype manifest
    chaos_dir = normalized_dir("chaos", exp)
    outputs: list[ArtifactRef] = []
    outputs.append(write_parquet_atomic(store, normalized_dir("ground_truth", exp) + "/part-synth.parquet", pa.Table.from_pylist(gt_rows, schema=_GT_SCHEMA)))
    outputs.append(write_parquet_atomic(store, normalized_dir("fault_windows", exp) + "/part-synth.parquet", pa.Table.from_pylist(fw_rows, schema=_FW_SCHEMA)))
    outputs.append(write_parquet_atomic(store, normalized_dir("gt_entities", exp) + "/part-synth.parquet", pa.Table.from_pylist(gte_rows, schema=_GTE_SCHEMA)))
    outputs.append(write_parquet_atomic(store, normalized_dir("events", exp) + "/part-synth.parquet", pa.Table.from_pylist([], schema=_EVENTS_SCHEMA)))
    outputs.append(write_parquet_atomic(
        store,
        normalized_dir("topology_entities", exp) + "/part-synth.parquet",
        pa.Table.from_pylist(sorted(topo_entities_rows, key=lambda r: r["entity_id"]), schema=_TOPO_ENT_SCHEMA),
    ))
    outputs.append(write_parquet_atomic(
        store,
        normalized_dir("topology_edges", exp) + "/part-synth.parquet",
        pa.Table.from_pylist(sorted(topo_edges_rows, key=lambda r: (r["src_entity_id"], r["dst_entity_id"], r["kind"])), schema=_TOPO_EDGE_SCHEMA),
    ))
    write_manifest(
        store,
        chaos_dir,
        Manifest(
            task_id=f"synth-chaos-{exp.scenario}-{exp.variant}-r{exp.repeat}",
            stage="normalize",
            subtype="chaos",
            run_id=exp.run_id,
            experiment_key=str(exp),
            definition_hashes=def_hashes,
            outputs=outputs,
            row_counts={"ground_truth": len(gt_rows), "topology_entities": len(topo_entities_rows)},
        ),
    )


def _commit_table(
    store: Store,
    table_name: str,
    subtype: str,
    exp: ExperimentKey,
    def_hashes: dict[str, str],
    table: pa.Table,
) -> None:
    d = normalized_dir(table_name, exp)
    ref = write_parquet_atomic(store, f"{d}/part-synth.parquet", table)
    write_manifest(
        store,
        d,
        Manifest(
            task_id=f"synth-{subtype}-{exp.scenario}-{exp.variant}-r{exp.repeat}",
            stage="normalize",
            subtype=subtype,
            run_id=exp.run_id,
            experiment_key=str(exp),
            definition_hashes=def_hashes,
            outputs=[ref],
            row_counts={table_name: table.num_rows},
        ),
    )


_METRICS_SCHEMA = pa.schema([
    ("ts_ms", pa.int64()), ("run_id", pa.string()), ("experiment_key", pa.string()),
    ("entity_id", pa.string()), ("entity_kind", pa.string()), ("host", pa.string()),
    ("service", pa.string()), ("container", pa.string()), ("metric_id", pa.string()),
    ("value", pa.float64()), ("source_series_hash", pa.string()), ("labels_json", pa.string()),
    ("schema_version", pa.string()),
])
_LOGS_SCHEMA = pa.schema([
    ("ts_ms", pa.int64()), ("run_id", pa.string()), ("experiment_key", pa.string()),
    ("entity_id", pa.string()), ("service", pa.string()), ("host", pa.string()),
    ("severity", pa.string()), ("body", pa.string()), ("trace_id", pa.string()),
    ("span_id", pa.string()), ("attributes_json", pa.string()), ("schema_version", pa.string()),
])
_SPANS_SCHEMA = pa.schema([
    ("trace_id", pa.string()), ("span_id", pa.string()), ("parent_span_id", pa.string()),
    ("run_id", pa.string()), ("experiment_key", pa.string()), ("service", pa.string()),
    ("peer_service", pa.string()), ("name", pa.string()), ("kind", pa.string()),
    ("start_ts_ms", pa.int64()), ("end_ts_ms", pa.int64()), ("duration_ms", pa.float64()),
    ("status_code", pa.string()), ("http_status", pa.int32()), ("entity_id", pa.string()),
    ("attributes_json", pa.string()), ("schema_version", pa.string()),
])
_GT_SCHEMA = pa.schema([
    ("run_id", pa.string()), ("experiment_key", pa.string()), ("scenario_id", pa.string()),
    ("variant", pa.string()), ("repeat_index", pa.int32()), ("mode", pa.string()),
    ("seed", pa.int64()), ("fault_type", pa.string()), ("status", pa.string()),
    ("requested_at_ms", pa.int64()), ("injected_at_ms", pa.int64()),
    ("effect_verified_at_ms", pa.int64()), ("reverted_at_ms", pa.int64()),
    ("baseline_start_ms", pa.int64()), ("baseline_end_ms", pa.int64()),
    ("fault_start_ms", pa.int64()), ("fault_end_ms", pa.int64()),
    ("recovery_start_ms", pa.int64()), ("recovery_end_ms", pa.int64()),
    ("root_cause_entity_id", pa.string()), ("affected_entity_ids_json", pa.string()),
    ("expected_symptoms_json", pa.string()), ("remediable_by_json", pa.string()),
    ("target_hosts_json", pa.string()), ("schema_version", pa.string()),
])
_FW_SCHEMA = pa.schema([
    ("run_id", pa.string()), ("experiment_key", pa.string()), ("fault_id", pa.string()),
    ("fault_type", pa.string()), ("target_hosts_json", pa.string()),
    ("requested_at_ms", pa.int64()), ("injected_at_ms", pa.int64()),
    ("effect_verified_at_ms", pa.int64()), ("reverted_at_ms", pa.int64()),
    ("status", pa.string()), ("schema_version", pa.string()),
])
_GTE_SCHEMA = pa.schema([
    ("run_id", pa.string()), ("experiment_key", pa.string()), ("role", pa.string()),
    ("entity_id", pa.string()), ("kind", pa.string()), ("service", pa.string()),
    ("host", pa.string()), ("name", pa.string()), ("container_id", pa.string()),
    ("schema_version", pa.string()),
])
_EVENTS_SCHEMA = pa.schema([
    ("ts_ms", pa.int64()), ("run_id", pa.string()), ("experiment_key", pa.string()),
    ("scenario_id", pa.string()), ("variant", pa.string()), ("event", pa.string()),
    ("fault_id", pa.string()), ("fault_type", pa.string()), ("detail", pa.string()),
    ("schema_version", pa.string()),
])
_TOPO_ENT_SCHEMA = pa.schema([
    ("run_id", pa.string()), ("experiment_key", pa.string()), ("entity_id", pa.string()),
    ("kind", pa.string()), ("host", pa.string()), ("service", pa.string()),
    ("container", pa.string()), ("os", pa.string()), ("tags_json", pa.string()),
    ("source", pa.string()), ("schema_version", pa.string()),
])
_TOPO_EDGE_SCHEMA = pa.schema([
    ("run_id", pa.string()), ("experiment_key", pa.string()), ("src_entity_id", pa.string()),
    ("dst_entity_id", pa.string()), ("kind", pa.string()), ("weight", pa.float64()),
    ("evidence", pa.string()), ("schema_version", pa.string()),
])
