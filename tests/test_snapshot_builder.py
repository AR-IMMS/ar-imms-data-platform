"""Tests for SnapshotBuilder horizons, immutable storage, checksums, and LGTM HTTP clients."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import pytest

from contracts.common import EvidenceRef
from contracts.v1 import (
    AssetGraphNodeV1,
    EvidenceRequestV1,
    HorizonWindowV1,
    InvestigationRequestV1,
)
from snapshot_builder import (
    SnapshotBuilder,
    SnapshotReader,
    compute_expanded_horizon,
    compute_fixed_horizons,
    compute_t_true_start_ms,
)
from snapshot_builder.clients import (
    ChangeEventRow,
    LogEntryRow,
    LokiReadOnlyClient,
    MetricPointRow,
    PrometheusReadOnlyClient,
    TempoReadOnlyClient,
    TraceSpanRow,
)
from storage.store import LocalFSStore


class _FakeMetrics:
    def fetch_metrics(
        self, nodes: list[AssetGraphNodeV1], window: HorizonWindowV1
    ) -> tuple[list[MetricPointRow], list[EvidenceRef]]:
        rows = [
            MetricPointRow(
                ts_ms=window.start_ms + 15_000,
                asset_ref=nodes[0].ref,
                node_id="node-01",
                metric_name="host.cpu.utilization",
                value=0.91,
                labels={"node_id": "node-01"},
            )
        ]
        ref = EvidenceRef(
            source="prometheus",
            query_ref="fake_cpu_query",
            window_start_ms=window.start_ms,
            window_end_ms=window.end_ms,
        )
        return rows, [ref]


class _FakeLogs:
    def fetch_logs(
        self, nodes: list[AssetGraphNodeV1], window: HorizonWindowV1
    ) -> tuple[list[LogEntryRow], list[EvidenceRef]]:
        rows = [
            LogEntryRow(
                ts_ms=window.start_ms + 1000,
                asset_ref=nodes[0].ref,
                node_id="node-01",
                service="edge-worker",
                severity="ERROR",
                body="connection refused to upstream 10.0.0.5:8080",
            )
        ]
        return rows, [EvidenceRef(source="loki", query_ref='{node_id="node-01"}')]


class _FailingTraces:
    def fetch_traces(
        self, nodes: list[AssetGraphNodeV1], window: HorizonWindowV1
    ) -> tuple[list[TraceSpanRow], list[EvidenceRef]]:
        raise RuntimeError("tempo unavailable")


class _FakeEvents:
    def fetch_events(
        self, nodes: list[AssetGraphNodeV1], window: HorizonWindowV1
    ) -> tuple[list[ChangeEventRow], list[EvidenceRef]]:
        return (
            [
                ChangeEventRow(
                    ts_ms=window.start_ms + 30_000,
                    asset_ref=nodes[0].ref,
                    event_type="deploy",
                    summary="Rolled edge-worker v2.1.0",
                )
            ],
            [EvidenceRef(source="r2", query_ref="events://deploy")],
        )


def test_fixed_three_horizons_and_round2_expansion() -> None:
    t_true = compute_t_true_start_ms(
        [{"starts_at": "2026-12-20T10:02:00Z"}, {"starts_at": "2026-12-20T10:05:00Z"}],
        buffer_seconds=120,
    )
    # 10:02:00Z - 120s == 10:00:00Z
    h = compute_fixed_horizons(t_true)
    assert h.micro.end_ms - h.micro.start_ms == 600_000  # ±5m
    assert h.meso.end_ms - h.meso.start_ms == 3_600_000  # 60m
    assert h.meso.start_ms - h.macro.start_ms == 86_400_000  # T - 24h

    exp_6h = compute_expanded_horizon(t_true, "6h")
    exp_24h = compute_expanded_horizon(t_true, "24h")
    assert exp_6h.end_ms - exp_6h.start_ms == 6 * 3600 * 1000
    assert exp_24h.end_ms - exp_24h.start_ms == 24 * 3600 * 1000


def test_build_v1_v2_roundtrip_strips_pdu_and_detects_tampering(tmp_path: Path) -> None:
    store = LocalFSStore(tmp_path)
    builder = SnapshotBuilder(
        store,
        metrics_client=_FakeMetrics(),
        logs_client=_FakeLogs(),
        traces_client=_FailingTraces(),
        events_client=_FakeEvents(),
    )
    req = InvestigationRequestV1(
        incident_id="inc-snap-01",
        alerts=[{"starts_at": "2026-12-20T10:02:00Z", "rule_uid": "cpu_high"}],
        assets=[
            {
                "asset_ref": "asset:srv-01",
                "asset_id": "srv-01",
                "type_code": "SERVER",
                "name": "Server 01",
                "telemetry": {"node_id": "node-01"},
            },
            {
                "asset_ref": "asset:pdu-01",
                "asset_id": "pdu-01",
                "type_code": "PDU",
                "name": "PDU 01",
            },
            {
                "asset_ref": "asset:crac-01",
                "asset_id": "crac-01",
                "type_code": "COOLING",
                "name": "CRAC 01",
            },
        ],
        edges=[
            {"edge_id": "e1", "src_asset_ref": "asset:srv-01", "dst_asset_ref": "asset:crac-01", "kind": "cooled_by"},
            {"edge_id": "e2", "src_asset_ref": "asset:srv-01", "dst_asset_ref": "asset:pdu-01", "kind": "powered_by"},
        ],
    )

    snap_v1, manifest_path = builder.build_v1(req)
    assert manifest_path == "snapshots/v1/inc-snap-01/v1/manifest.json"
    assert snap_v1.snapshot_version == 1
    assert "traces_micro" in snap_v1.missing_sources
    assert [n.ref for n in snap_v1.asset_graph.nodes] == ["asset:srv-01", "asset:crac-01"]
    assert [e.kind for e in snap_v1.asset_graph.edges] == ["cooled_by"]

    # Manifest must store URIs, never raw telemetry arrays.
    raw_manifest = json.loads(store.read_bytes(manifest_path).decode("utf-8"))
    assert "metrics_meso_uri" in raw_manifest["artifacts"]
    assert "metrics_meso" not in raw_manifest

    reader = SnapshotReader(store)
    loaded = reader.load_manifest(manifest_path)
    data = reader.load_data(loaded)
    assert len(data.metrics_meso) == 1
    assert len(data.metrics_macro_baseline) == 1
    assert len(data.logs_micro) == 1
    assert len(data.change_events_meso) == 1
    assert data.traces_micro == []

    # Round-2 expansion keeps v1 intact and writes v2 separately.
    ev_req = EvidenceRequestV1(
        incident_id="inc-snap-01",
        base_snapshot_id=snap_v1.snapshot_id,
        missing_sources=["metrics"],
        requested_horizon="6h",
        reason="Slow burn predates 60m meso horizon.",
    )
    snap_v2, v2_path = builder.build_v2(snap_v1, ev_req)
    assert snap_v2.snapshot_version == 2
    assert snap_v2.horizons.expanded is not None
    assert store.exists(manifest_path)
    assert store.exists(v2_path)

    # Tampering must be caught by SHA-256 verification.
    raw_manifest["incident_id"] = "tampered"
    store.write_atomic(manifest_path, json.dumps(raw_manifest).encode("utf-8"))
    with pytest.raises(ValueError, match="checksum mismatch"):
        reader.load_manifest(manifest_path)


def test_lgtm_readonly_http_clients_parse_responses() -> None:
    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            body: dict[str, Any]
            if self.path.startswith("/api/v1/query_range"):
                body = {
                    "status": "success",
                    "data": {
                        "result": [
                            {
                                "metric": {"node_id": "node-01"},
                                "values": [[1700000000, "0.77"]],
                            }
                        ]
                    },
                }
            elif self.path.startswith("/loki/api/v1/query_range"):
                body = {
                    "status": "success",
                    "data": {
                        "result": [
                            {
                                "stream": {"node_id": "node-01", "service_name": "api", "severity": "error"},
                                "values": [["1700000000000000000", "boom timeout"]],
                            }
                        ]
                    },
                }
            elif self.path.startswith("/api/search"):
                body = {
                    "traces": [
                        {
                            "traceID": "abc123",
                            "rootServiceName": "api",
                            "startTimeUnixNano": 1700000000000000000,
                            "durationMs": 412.5,
                            "status": "STATUS_CODE_ERROR",
                        }
                    ]
                }
            else:
                self.send_response(404)
                self.end_headers()
                return
            payload = json.dumps(body).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, format: str, *args: Any) -> None:
            _ = (format, args)

    server = HTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{port}"
        nodes = [
            AssetGraphNodeV1(
                ref="workload:api",
                kind="workload",
                id="api",
                name="api",
                labels={"node_id": "node-01", "service_name": "api"},
            )
        ]
        win = HorizonWindowV1(start_ms=1_699_999_900_000, end_ms=1_700_000_100_000, step_s=15)

        m_rows, m_refs = PrometheusReadOnlyClient(base, queries={"cpu": 'm{{node_id=~"{node_regex}"}}'}).fetch_metrics(nodes, win)
        assert len(m_rows) == 1 and m_rows[0].value == pytest.approx(0.77) and m_refs[0].source == "prometheus"

        l_rows, l_refs = LokiReadOnlyClient(base).fetch_logs(nodes, win)
        assert len(l_rows) == 1 and l_rows[0].severity == "ERROR" and l_refs[0].source == "loki"

        t_rows, t_refs = TempoReadOnlyClient(base).fetch_traces(nodes, win)
        assert len(t_rows) == 1 and t_rows[0].trace_id == "abc123" and t_refs[0].source == "tempo"
    finally:
        server.shutdown()
        server.server_close()


def test_tempo_otlp_span_tree_loki_backward_severity_and_builder_logs(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    seen_loki_query: list[str] = []

    class _DetailHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            body: dict[str, Any]
            if self.path.startswith("/loki/api/v1/query_range"):
                seen_loki_query.append(self.path)
                body = {
                    "status": "success",
                    "data": {
                        "result": [
                            {
                                "stream": {"node_id": "node-01", "service_name": "api"},
                                "values": [
                                    ["1700000020000000000", "Unhandled exception: connection timeout"],
                                    ["1700000010000000000", "request started normally"],
                                    ["1700000030000000000", "FATAL panic shutting down"],
                                ],
                            }
                        ]
                    },
                }
            elif self.path.startswith("/api/search"):
                body = {
                    "traces": [
                        {
                            "traceID": "t-tree-1",
                            "rootServiceName": "frontend",
                            "startTimeUnixNano": 1_700_000_000_000_000_000,
                            "durationMs": 320.0,
                            "status": "STATUS_CODE_ERROR",
                        }
                    ]
                }
            elif self.path == "/api/traces/t-tree-1":
                body = {
                    "batches": [
                        {
                            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "frontend"}}]},
                            "scopeSpans": [
                                {
                                    "spans": [
                                        {
                                            "traceId": "t-tree-1",
                                            "spanId": "sp-root",
                                            "parentSpanId": "",
                                            "startTimeUnixNano": "1700000000000000000",
                                            "endTimeUnixNano": "1700000000320000000",
                                            "status": {"code": 1},
                                        }
                                    ]
                                }
                            ],
                        },
                        {
                            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout"}}]},
                            "scopeSpans": [
                                {
                                    "spans": [
                                        {
                                            "traceId": "t-tree-1",
                                            "spanId": "sp-child",
                                            "parentSpanId": "sp-root",
                                            "startTimeUnixNano": "1700000000010000000",
                                            "endTimeUnixNano": "1700000000310000000",
                                            "status": {"code": 2},
                                            "attributes": [{"key": "http.response.status_code", "value": {"intValue": "503"}}],
                                        }
                                    ]
                                }
                            ],
                        },
                    ]
                }
            else:
                self.send_response(404)
                self.end_headers()
                return
            payload = json.dumps(body).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, format: str, *args: Any) -> None:
            _ = (format, args)

    server = HTTPServer(("127.0.0.1", 0), _DetailHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{port}"
        nodes = [
            AssetGraphNodeV1(
                ref="workload:frontend",
                kind="workload",
                id="frontend",
                name="frontend",
                labels={"node_id": "node-01", "service_name": "frontend"},
            ),
            AssetGraphNodeV1(
                ref="workload:checkout",
                kind="workload",
                id="checkout",
                name="checkout",
                labels={"service_name": "checkout"},
            ),
        ]
        win = HorizonWindowV1(start_ms=1_699_999_900_000, end_ms=1_700_000_100_000, step_s=15)

        l_rows, _ = LokiReadOnlyClient(base).fetch_logs(nodes, win)
        assert any("direction=backward" in q for q in seen_loki_query)
        assert [r.ts_ms for r in l_rows] == sorted(r.ts_ms for r in l_rows)
        assert [r.severity for r in l_rows] == ["INFO", "ERROR", "FATAL"]

        t_rows, _ = TempoReadOnlyClient(base).fetch_traces(nodes, win)
        assert len(t_rows) == 2
        by_span = {r.span_id: r for r in t_rows}
        assert by_span["sp-root"].self_duration_ms == pytest.approx(20.0)
        assert by_span["sp-child"].parent_span_id == "sp-root"
        assert by_span["sp-child"].self_duration_ms == pytest.approx(300.0)
        assert by_span["sp-child"].status_code == "STATUS_CODE_ERROR"
        assert by_span["sp-child"].http_status == 503
    finally:
        server.shutdown()
        server.server_close()

    # Verify SnapshotBuilder logs warnings instead of silently swallowing exceptions.
    store = LocalFSStore(tmp_path)
    builder = SnapshotBuilder(store, traces_client=_FailingTraces())
    req = InvestigationRequestV1(
        incident_id="inc-warn-log",
        alerts=[{"starts_at": "2026-12-20T10:02:00Z"}],
        assets=[{"asset_ref": "asset:srv-01", "type_code": "SERVER", "name": "Srv 1"}],
    )
    with caplog.at_level("WARNING", logger="snapshot_builder.builder"):
        builder.build_v1(req)
    assert any("traces_micro" in rec.message and "tempo unavailable" in rec.message for rec in caplog.records)
