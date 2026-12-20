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
