"""Tests for the 6-block arimms_dp pipeline over IncidentSnapshotV1."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from arimms_dp.fusion import apply_maintenance_filter
from arimms_dp.metrics.snapshot_scorer import score_snapshot_metrics
from arimms_dp.pipeline import run_arimms_dp
from contracts.common import EvidenceRef
from contracts.v1 import (
    AnomalyFindingV1,
    AssetGraphNodeV1,
    HorizonWindowV1,
    InvestigationRequestV1,
)
from snapshot_builder import SnapshotBuilder, SnapshotReader
from snapshot_builder.clients import ChangeEventRow, LogEntryRow, MetricPointRow
from storage.store import LocalFSStore

_T0_MS = int(datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)


def test_macro_t24h_baseline_catches_flat_incident() -> None:
    # Meso window is flat at 0.90 (in-window baseline would miss it completely!),
    # while Macro T-24h baseline sits cleanly around 0.20.
    macro = [
        {"ts_ms": _T0_MS - 86_400_000 + i * 15_000, "asset_ref": "asset:srv-01", "metric_name": "cpu", "value": 0.20 + (i % 3) * 0.005}
        for i in range(20)
    ]
    meso = [
        {"ts_ms": _T0_MS - 600_000 + i * 15_000, "asset_ref": "asset:srv-01", "metric_name": "cpu", "value": 0.90}
        for i in range(20)
    ]
    findings, notes = score_snapshot_metrics(meso, macro, snapshot_id="snap-flat")
    assert notes == []
    assert len(findings) == 1
    assert findings[0].baseline is not None and float(findings[0].baseline) < 0.25
    assert findings[0].observed == 0.9
    assert findings[0].score > 0.9


def test_maintenance_filter_respects_time_window() -> None:
    inside = AnomalyFindingV1(
        asset_ref="asset:srv-01",
        signal_type="metric",
        signal_name="cpu",
        onset_at="2026-12-20T10:05:00Z",
        score=0.9,
        deviation="z=8.0",
    )
    outside = AnomalyFindingV1(
        asset_ref="asset:srv-01",
        signal_type="metric",
        signal_name="mem",
        onset_at="2026-12-20T11:30:00Z",
        score=0.85,
        deviation="z=7.0",
    )
    filtered = apply_maintenance_filter(
        [inside, outside],
        [{"asset_ref": "asset:srv-01", "start_at": "2026-12-20T10:00:00Z", "end_at": "2026-12-20T11:00:00Z"}],
    )
    assert filtered[0].suppressed == "maintenance"
    assert filtered[1].suppressed is None


def test_full_snapshot_pipeline_ranks_uninstrumented_cooling_ancestor(tmp_path: Path) -> None:
    class _ThermalMetrics:
        def fetch_metrics(
            self, nodes: list[AssetGraphNodeV1], window: HorizonWindowV1
        ) -> tuple[list[MetricPointRow], list[EvidenceRef]]:
            is_macro = window.end_ms < _T0_MS - 3600_000
            rows: list[MetricPointRow] = []
            for n in nodes:
                if n.ref not in {"asset:srv-01", "asset:srv-02"}:
                    continue
                for i in range(12):
                    val = 52.0 + (i % 2) * 0.5 if is_macro else 88.0 + (i % 2) * 0.5
                    rows.append(
                        MetricPointRow(
                            ts_ms=window.start_ms + i * 15_000,
                            asset_ref=n.ref,
                            node_id=n.labels.get("node_id", ""),
                            metric_name="host.thermal.max_temp_c",
                            value=val,
                        )
                    )
            return rows, [EvidenceRef(source="prometheus", query_ref="thermal")]

    class _BurstLogs:
        def fetch_logs(
            self, nodes: list[AssetGraphNodeV1], window: HorizonWindowV1
        ) -> tuple[list[LogEntryRow], list[EvidenceRef]]:
            _ = nodes
            rows = [
                LogEntryRow(
                    ts_ms=window.start_ms + 120_000 + i * 5000,
                    asset_ref="asset:srv-01",
                    node_id="node-01",
                    service="kernel",
                    severity="ERROR",
                    body=f"thermal throttling cpu core {i} temp 92 C",
                )
                for i in range(4)
            ]
            return rows, [EvidenceRef(source="loki", query_ref='{severity="error"}')]

    class _DeployEvents:
        def fetch_events(
            self, nodes: list[AssetGraphNodeV1], window: HorizonWindowV1
        ) -> tuple[list[ChangeEventRow], list[EvidenceRef]]:
            _ = nodes
            return (
                [ChangeEventRow(ts_ms=window.start_ms + 60_000, asset_ref="rack:r1", event_type="airflow", summary="Filter swap delayed")],
                [EvidenceRef(source="r2", query_ref="events://airflow")],
            )

    store = LocalFSStore(tmp_path)
    builder = SnapshotBuilder(
        store,
        metrics_client=_ThermalMetrics(),
        logs_client=_BurstLogs(),
        events_client=_DeployEvents(),
    )
    req = InvestigationRequestV1(
        incident_id="inc-cooling-01",
        alerts=[{"starts_at": "2026-12-20T10:02:00Z"}],
        assets=[
            {"asset_ref": "asset:srv-01", "type_code": "SERVER", "name": "Srv1", "telemetry": {"node_id": "node-01"}},
            {"asset_ref": "asset:srv-02", "type_code": "SERVER", "name": "Srv2", "telemetry": {"node_id": "node-02"}},
            {"asset_ref": "rack:r1", "kind": "rack", "name": "Rack R1"},
            {"asset_ref": "asset:crac-01", "type_code": "COOLING", "name": "CRAC 01"},
        ],
        edges=[
            {"edge_id": "e1", "src_asset_ref": "rack:r1", "dst_asset_ref": "asset:srv-01", "kind": "contains"},
            {"edge_id": "e2", "src_asset_ref": "rack:r1", "dst_asset_ref": "asset:srv-02", "kind": "contains"},
            {"edge_id": "e3", "src_asset_ref": "rack:r1", "dst_asset_ref": "asset:crac-01", "kind": "cooled_by"},
        ],
    )

    snap, manifest_path = builder.build_v1(req)
    reader = SnapshotReader(store)
    loaded = reader.load_manifest(manifest_path)
    data = reader.load_data(loaded)

    bundle = run_arimms_dp(
        loaded,
        metrics_meso=data.metrics_meso,
        metrics_macro_baseline=data.metrics_macro_baseline,
        logs_micro=data.logs_micro,
        traces_micro=data.traces_micro,
        change_events_meso=data.change_events_meso,
    )
    assert bundle.snapshot_id == snap.snapshot_id
    # Both metrics (srv-01, srv-02), Drain3 log burst, and airflow event must be fused.
    sig_types = {f.signal_type for f in bundle.findings}
    assert {"metric", "log", "event"} <= sig_types
    # Uninstrumented cooling ancestor (rack:r1 / asset:crac-01) must surface in Top-2 hypotheses!
    top2_refs = [h["root_asset_ref"] for h in bundle.rca_hypotheses[:2]]
    assert "asset:crac-01" in top2_refs or "rack:r1" in top2_refs
    # Uninstrumented physical nodes report not_applicable instead of false missing_data.
    assert "asset:crac-01:metrics" in bundle.not_applicable
    assert "rack:r1:metrics" in bundle.not_applicable
    assert "asset:crac-01:metrics" not in bundle.missing_data


def test_mad_zero_piecewise_flat_baseline_avoids_false_alarm() -> None:
    # Quantized baseline where 70% of points sit at 0.17 -> MAD == 0.0, std > 0.
    macro_vals = [0.17] * 14 + [0.40] * 6
    macro = [
        {
            "ts_ms": _T0_MS - 86_400_000 + i * 60_000,
            "asset_ref": "asset:srv-flat-01",
            "metric_name": "queue_ratio",
            "value": v,
        }
        for i, v in enumerate(macro_vals)
    ]
    meso_vals = [0.22, 0.25, 0.31, 0.24, 0.27, 0.23, 0.29, 0.26]
    meso = [
        {
            "ts_ms": _T0_MS + i * 60_000,
            "asset_ref": "asset:srv-flat-01",
            "metric_name": "queue_ratio",
            "value": v,
        }
        for i, v in enumerate(meso_vals)
    ]
    findings, notes = score_snapshot_metrics(meso, macro, snapshot_id="snap-mad0")
    assert notes == []
    assert findings == []


def test_single_sample_spike_filtered_by_consecutive_persistence() -> None:
    macro = [
        {
            "ts_ms": _T0_MS - 86_400_000 + i * 60_000,
            "asset_ref": "asset:srv-spike-01",
            "metric_name": "latency_ms",
            "value": 10.0 + (0.1 if i % 2 == 0 else -0.1),
        }
        for i in range(20)
    ]
    single_spike = [
        {
            "ts_ms": _T0_MS + i * 60_000,
            "asset_ref": "asset:srv-spike-01",
            "metric_name": "latency_ms",
            "value": 25.0 if i == 5 else 10.0,
        }
        for i in range(12)
    ]
    findings_single, _ = score_snapshot_metrics(single_spike, macro, snapshot_id="snap-spike-1")
    assert findings_single == []

    sustained_spike = [
        {
            "ts_ms": _T0_MS + i * 60_000,
            "asset_ref": "asset:srv-spike-01",
            "metric_name": "latency_ms",
            "value": 25.0 if i in (5, 6) else 10.0,
        }
        for i in range(12)
    ]
    findings_sustained, _ = score_snapshot_metrics(sustained_spike, macro, snapshot_id="snap-spike-2")
    assert len(findings_sustained) == 1
    expected_onset = datetime.fromtimestamp((_T0_MS + 5 * 60_000) / 1000.0, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    assert findings_sustained[0].onset_at == expected_onset


def test_pipeline_causal_strength_ranks_strong_early_root_over_weak_late_leaf() -> None:
    macro = [
        {
            "ts_ms": _T0_MS - 86_400_000 + i * 15_000,
            "asset_ref": ref,
            "metric_name": f"{ref}_lat",
            "value": 10.0 + (0.2 if i % 2 == 0 else -0.2),
        }
        for ref in ("workload:checkout", "workload:catalog")
        for i in range(20)
    ]
    meso = [
        {
            "ts_ms": _T0_MS + i * 15_000,
            "asset_ref": "workload:checkout",
            "metric_name": "workload:checkout_lat",
            "value": 45.0 if i >= 4 else 10.0,  # early huge spike (~z=175)
        }
        for i in range(24)
    ] + [
        {
            "ts_ms": _T0_MS + i * 15_000,
            "asset_ref": "workload:catalog",
            "metric_name": "workload:catalog_lat",
            "value": 12.0 if i >= 16 else 10.0,  # late modest bump (~z=10)
        }
        for i in range(24)
    ]
    from contracts.v1 import AssetGraphEdgeV1, AssetGraphSnapshotV1, SnapshotArtifactURIsV1, SnapshotHorizonsV1, IncidentSnapshotV1

    snap = IncidentSnapshotV1(
        snapshot_id="snap-rca-onset",
        incident_id="inc-rca-onset",
        t_true_start_ms=_T0_MS,
        horizons=SnapshotHorizonsV1(
            micro=HorizonWindowV1(start_ms=_T0_MS, end_ms=_T0_MS + 360_000),
            meso=HorizonWindowV1(start_ms=_T0_MS, end_ms=_T0_MS + 360_000),
            macro=HorizonWindowV1(start_ms=_T0_MS - 86_400_000, end_ms=_T0_MS - 86_040_000),
        ),
        asset_graph=AssetGraphSnapshotV1(
            graph_version="g-rca-onset",
            generated_at="2026-12-21T00:00:00Z",
            nodes=[
                AssetGraphNodeV1(ref="rack:r1", kind="rack", id="r1", name="R1"),
                AssetGraphNodeV1(ref="asset:srv-1", kind="asset", id="srv-1", name="S1", asset_type="SERVER"),
                AssetGraphNodeV1(ref="asset:srv-2", kind="asset", id="srv-2", name="S2", asset_type="SERVER"),
                AssetGraphNodeV1(ref="workload:checkout", kind="workload", id="checkout", name="checkout"),
                AssetGraphNodeV1(ref="workload:catalog", kind="workload", id="catalog", name="catalog"),
            ],
            edges=[
                AssetGraphEdgeV1(id="e1", kind="contains", src_ref="rack:r1", dst_ref="asset:srv-1"),
                AssetGraphEdgeV1(id="e2", kind="contains", src_ref="rack:r1", dst_ref="asset:srv-2"),
                AssetGraphEdgeV1(id="e3", kind="runs_on", src_ref="workload:checkout", dst_ref="asset:srv-1"),
                AssetGraphEdgeV1(id="e4", kind="runs_on", src_ref="workload:catalog", dst_ref="asset:srv-2"),
                AssetGraphEdgeV1(id="e5", kind="depends_on", src_ref="workload:checkout", dst_ref="workload:catalog"),
            ],
        ),
        artifacts=SnapshotArtifactURIsV1(),
        sha256="deadbeef",
    )
    bundle = run_arimms_dp(
        snap,
        metrics_meso=meso,
        metrics_macro_baseline=macro,
        logs_micro=[],
        traces_micro=[],
        change_events_meso=[],
    )
    assert bundle.rca_hypotheses
    assert bundle.rca_hypotheses[0]["root_asset_ref"] == "workload:checkout"


def test_heavy_tailed_baseline_burst_inside_envelope_avoids_false_alarm() -> None:
    # 100-point baseline: 94 near 0.002 + 6 healthy bursts up to 0.60.
    base_vals = [0.002] * 94 + [0.25, 0.35, 0.45, 0.50, 0.55, 0.60]
    macro = [
        {
            "ts_ms": _T0_MS - 86_400_000 + i * 60_000,
            "asset_ref": "asset:srv-tail-01",
            "metric_name": "burst_queue",
            "value": v,
        }
        for i, v in enumerate(base_vals)
    ]
    normal_meso = [
        {
            "ts_ms": _T0_MS + i * 60_000,
            "asset_ref": "asset:srv-tail-01",
            "metric_name": "burst_queue",
            "value": 0.45 if i in (4, 5) else 0.01,
        }
        for i in range(12)
    ]
    findings_norm, _ = score_snapshot_metrics(normal_meso, macro, snapshot_id="snap-tail-norm")
    assert findings_norm == []

    extreme_meso = [
        {
            "ts_ms": _T0_MS + i * 60_000,
            "asset_ref": "asset:srv-tail-01",
            "metric_name": "burst_queue",
            "value": 1.80 if i in (4, 5) else 0.01,
        }
        for i in range(12)
    ]
    findings_ext, _ = score_snapshot_metrics(extreme_meso, macro, snapshot_id="snap-tail-ext")
    assert len(findings_ext) == 1


def test_log_scorer_suppresses_chronic_steady_state_warnings_and_catches_new_burst() -> None:
    from arimms_dp.logs.snapshot_scorer import score_snapshot_logs

    logs: list[dict[str, object]] = []
    # Service A emits chronic steady-state retry errors every minute for 6 minutes.
    for minute in range(6):
        for j in range(10):
            logs.append(
                {
                    "ts_ms": _T0_MS + minute * 60_000 + j * 5_000,
                    "asset_ref": "workload:svc-a",
                    "severity": "ERROR",
                    "body": f"RetryExec I/O exception connection refused attempt={j}",
                }
            )
    # Service B is healthy for 4 minutes, then bursts 8 new errors in minute 5.
    for j in range(8):
        logs.append(
            {
                "ts_ms": _T0_MS + 5 * 60_000 + j * 4_000,
                "asset_ref": "workload:svc-b",
                "severity": "ERROR",
                "body": f"DBPoolTimeout failed acquiring connection req={j}",
            }
        )

    findings = score_snapshot_logs(
        logs,
        snapshot_id="snap-log-base",
        t_true_start_ms=_T0_MS + 240_000,
    )
    assert len(findings) == 1
    assert findings[0].asset_ref == "workload:svc-b"
    assert findings[0].baseline == 0.0
    assert findings[0].observed == 8.0


def test_trace_scorer_self_time_attributes_delay_to_callee_not_caller() -> None:
    from arimms_dp.traces_events.snapshot_scorer import score_snapshot_traces_and_events
    from contracts.v1 import (
        AssetGraphEdgeV1,
        AssetGraphSnapshotV1,
        IncidentSnapshotV1,
        SnapshotArtifactURIsV1,
        SnapshotHorizonsV1,
    )

    traces: list[dict[str, object]] = []
    # 12 pre-fault traces (first 3 min) + 12 post-fault traces (last 3 min).
    # Caller self-time stays 10ms throughout; callee injects +300ms delay after inject.
    for i in range(24):
        ts = _T0_MS + i * 15_000
        callee_ms = 10.0 + (i % 3) if i < 12 else 300.0
        caller_self = 10.0 + (i % 2)
        tid = f"tr-{i:03d}"
        traces.append(
            {
                "trace_id": tid,
                "span_id": f"sp-parent-{i}",
                "parent_span_id": "",
                "asset_ref": "workload:frontend",
                "service": "frontend",
                "start_ts_ms": ts,
                "duration_ms": caller_self + callee_ms,
                "status_code": "STATUS_CODE_OK",
                "http_status": 200,
            }
        )
        traces.append(
            {
                "trace_id": tid,
                "span_id": f"sp-child-{i}",
                "parent_span_id": f"sp-parent-{i}",
                "asset_ref": "workload:checkoutservice",
                "service": "checkoutservice",
                "start_ts_ms": ts + 2,
                "duration_ms": callee_ms,
                "status_code": "STATUS_CODE_OK",
                "http_status": 200,
            }
        )

    findings = score_snapshot_traces_and_events(
        traces,
        [],
        snapshot_id="snap-trace-self",
        t_true_start_ms=_T0_MS + 180_000,
    )
    assert len(findings) == 1
    assert findings[0].asset_ref == "workload:checkoutservice"
    assert findings[0].signal_name == "trace.red.self_latency_ms"
    assert findings[0].causal_z is not None and findings[0].causal_z >= 3.5

    snap = IncidentSnapshotV1(
        snapshot_id="snap-trace-self",
        incident_id="inc-trace-self",
        t_true_start_ms=_T0_MS + 180_000,
        horizons=SnapshotHorizonsV1(
            micro=HorizonWindowV1(start_ms=_T0_MS, end_ms=_T0_MS + 360_000),
            meso=HorizonWindowV1(start_ms=_T0_MS, end_ms=_T0_MS + 360_000),
            macro=HorizonWindowV1(start_ms=_T0_MS - 86_400_000, end_ms=_T0_MS - 86_040_000),
        ),
        asset_graph=AssetGraphSnapshotV1(
            graph_version="g-trace-self",
            generated_at="2026-12-21T00:00:00Z",
            nodes=[
                AssetGraphNodeV1(ref="workload:frontend", kind="workload", id="frontend", name="frontend"),
                AssetGraphNodeV1(ref="workload:checkoutservice", kind="workload", id="checkoutservice", name="checkoutservice"),
            ],
            edges=[
                AssetGraphEdgeV1(id="e1", kind="depends_on", src_ref="workload:frontend", dst_ref="workload:checkoutservice"),
            ],
        ),
        artifacts=SnapshotArtifactURIsV1(),
        sha256="deadbeef",
    )
    bundle = run_arimms_dp(
        snap,
        metrics_meso=[],
        metrics_macro_baseline=[],
        logs_micro=[],
        traces_micro=traces,
        change_events_meso=[],
    )
    assert bundle.rca_hypotheses[0]["root_asset_ref"] == "workload:checkoutservice"


def test_single_baseline_spike_does_not_mute_metric_alert_for_24h() -> None:
    """Pure p99/p01 floor ensures 1/240 outlier in macro baseline never suppresses real faults."""
    from arimms_dp.metrics.snapshot_scorer import score_snapshot_metrics

    macro = [
        {
            "ts_ms": _T0_MS - 86_400_000 + i * 60_000,
            "asset_ref": "asset:host-01",
            "metric_name": "cpu_usage",
            "value": 100.0 if i == 10 else 0.1 + (0.01 if i % 2 == 0 else -0.01),
        }
        for i in range(240)
    ]
    meso = [
        {
            "ts_ms": _T0_MS + i * 15_000,
            "asset_ref": "asset:host-01",
            "metric_name": "cpu_usage",
            "value": 5.0 if i >= 4 else 0.1,
        }
        for i in range(12)
    ]
    findings, _ = score_snapshot_metrics(meso, macro, snapshot_id="snap-spike-proof")
    assert len(findings) == 1
    assert findings[0].causal_z is not None and findings[0].causal_z >= 3.5


def test_log_scorer_never_uses_future_logs_to_suppress_minute_zero_burst() -> None:
    """Zero lookahead: without pre-fault logs, later logs must not suppress an initial burst."""
    from arimms_dp.logs.snapshot_scorer import score_snapshot_logs

    logs: list[dict[str, object]] = []
    # Burst of 6 errors in minute 0.
    for j in range(6):
        logs.append(
            {
                "ts_ms": _T0_MS + j * 5_000,
                "asset_ref": "workload:svc-early",
                "severity": "ERROR",
                "body": f"SocketTimeout upstream failed id={j}",
            }
        )
    # Later chronic errors in minutes 2..5 (strictly in the future relative to burst).
    for minute in range(2, 6):
        for j in range(6):
            logs.append(
                {
                    "ts_ms": _T0_MS + minute * 60_000 + j * 5_000,
                    "asset_ref": "workload:svc-early",
                    "severity": "ERROR",
                    "body": f"SocketTimeout upstream failed id={minute}-{j}",
                }
            )

    findings = score_snapshot_logs(logs, snapshot_id="snap-log-nolookahead")
    assert len(findings) == 1
    assert findings[0].baseline == 0.0
    assert findings[0].observed == 6.0


def test_trace_scorer_without_t_true_start_uses_static_fallback_only() -> None:
    """Zero lookahead: omitting t_true_start_ms must NOT split the window at 0.45."""
    from arimms_dp.traces_events.snapshot_scorer import score_snapshot_traces_and_events

    traces = [
        {
            "trace_id": f"tr-{i}",
            "span_id": f"sp-{i}",
            "parent_span_id": "",
            "asset_ref": "workload:svc-slow",
            "service": "svc-slow",
            "start_ts_ms": _T0_MS + i * 15_000,
            "duration_ms": 10.0 if i < 12 else 200.0,  # Below static 500ms threshold.
            "status_code": "STATUS_CODE_OK",
            "http_status": 200,
        }
        for i in range(24)
    ]
    # Without t_true_start_ms: static fallback (p95=200ms <= 500ms) -> no finding.
    assert score_snapshot_traces_and_events(traces, [], snapshot_id="snap-no-boundary") == []
    # With explicit causal boundary: pre-fault vs active self-latency triggers finding.
    findings = score_snapshot_traces_and_events(
        traces,
        [],
        snapshot_id="snap-with-boundary",
        t_true_start_ms=_T0_MS + 180_000,
    )
    assert len(findings) == 1
    assert findings[0].causal_z is not None and findings[0].causal_z >= 3.5


def test_pipeline_causal_strength_reads_numeric_causal_z_without_regex() -> None:
    """_finding_causal_strength must consume structured causal_z directly."""
    from arimms_dp.pipeline import _finding_causal_strength
    from contracts.v1 import AnomalyFindingV1

    f_num = AnomalyFindingV1(
        asset_ref="asset:a",
        signal_type="metric",
        signal_name="cpu",
        onset_at="2026-12-21T00:00:00Z",
        score=0.2,
        causal_z=50.0,
        deviation="no-z-token-here",
    )
    f_str_only = AnomalyFindingV1(
        asset_ref="asset:b",
        signal_type="metric",
        signal_name="cpu",
        onset_at="2026-12-21T00:00:00Z",
        score=0.2,
        causal_z=None,
        deviation="z=50.00",
    )
    assert _finding_causal_strength(f_num) > _finding_causal_strength(f_str_only)
    assert round(_finding_causal_strength(f_str_only), 4) == 0.6


def test_pipeline_computes_horizon_relative_staleness_lag() -> None:
    """Stale telemetry (>120s behind horizon end) must report real lag_s, never 0.0."""
    from contracts.v1 import (
        AssetGraphSnapshotV1,
        IncidentSnapshotV1,
        SnapshotHorizonsV1,
    )

    meso_end = _T0_MS + 300_000
    micro_end = _T0_MS + 300_000
    snap = IncidentSnapshotV1(
        snapshot_id="snap-stale-01",
        incident_id="inc-stale-01",
        t_true_start_ms=_T0_MS,
        sha256="0" * 64,
        horizons=SnapshotHorizonsV1(
            micro=HorizonWindowV1(start_ms=_T0_MS - 300_000, end_ms=micro_end),
            meso=HorizonWindowV1(start_ms=_T0_MS - 3_600_000, end_ms=meso_end, step_s=15),
            macro=HorizonWindowV1(
                start_ms=_T0_MS - 90_000_000,
                end_ms=_T0_MS - 86_400_000,
                step_s=60,
            ),
        ),
        asset_graph=AssetGraphSnapshotV1(
            graph_version="agv-stale",
            generated_at="2026-12-20T10:05:00Z",
            nodes=[
                AssetGraphNodeV1(
                    ref="asset:fresh",
                    kind="asset",
                    id="fresh",
                    name="Fresh",
                    asset_type="NODE",
                    labels={"node_id": "node-fresh"},
                ),
                AssetGraphNodeV1(
                    ref="asset:stale",
                    kind="asset",
                    id="stale",
                    name="Stale",
                    asset_type="NODE",
                    labels={"node_id": "node-stale"},
                ),
            ],
            edges=[],
        ),
    )

    metrics_meso = [
        {"ts_ms": meso_end - 30_000, "asset_ref": "asset:fresh", "metric_name": "cpu", "value": 0.2},
        # 50 minutes (3000s) before meso_end -> stale!
        {"ts_ms": meso_end - 3_000_000, "asset_ref": "asset:stale", "metric_name": "cpu", "value": 0.2},
    ]
    logs_micro = [
        {"ts_ms": micro_end - 10_000, "asset_ref": "asset:fresh", "severity": "INFO", "body": "ok"},
        {"ts_ms": micro_end - 180_000, "asset_ref": "asset:stale", "severity": "INFO", "body": "old"},
    ]

    bundle = run_arimms_dp(
        snap,
        metrics_meso=metrics_meso,
        metrics_macro_baseline=[],
        logs_micro=logs_micro,
        traces_micro=[],
        change_events_meso=[],
    )

    assert "asset:fresh:metrics" not in bundle.missing_data
    assert "asset:fresh:logs" not in bundle.missing_data
    assert "asset:stale:metrics" in bundle.missing_data
    assert "asset:stale:logs" in bundle.missing_data
    assert bundle.ext["staleness_s"]["asset:stale:metrics"] == 3000.0
    assert bundle.ext["staleness_s"]["asset:stale:logs"] == 180.0
    assert "asset:fresh:metrics" not in bundle.ext["staleness_s"]
