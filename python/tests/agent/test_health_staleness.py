from __future__ import annotations

import httpx
import pytest

from arimms_dp.agent.budget import ToolBudget
from arimms_dp.agent.config import AgentSettings
from arimms_dp.agent.contracts import InvestigationContext
from arimms_dp.agent.http_readonly import ReadOnlyHttpClient
from arimms_dp.agent.tools.base import ToolContext, ToolRegistry
from arimms_dp.agent.tools.context_tools import GET_ASSET_GRAPH_SPEC, GET_INCIDENT_SPEC
from arimms_dp.agent.tools.health import GET_ASSET_HEALTH_SPEC
from arimms_dp.agent.tools.metrics import QUERY_METRICS_SPEC


def _sample_context() -> InvestigationContext:
    return InvestigationContext.model_validate(
        {
            "investigation_id": "inv-1",
            "incident_id": "inc-1",
            "title": "Latency spike on edge-gateway",
            "severity": "CRITICAL",
            "status": "INVESTIGATING",
            "root_asset_ref": "workload:edge-gateway",
            "asset_refs": ["workload:edge-gateway", "workload:edge-worker"],
            "blast_radius_asset_refs": ["workload:edge-gateway"],
            "graph_version": "agv1_test",
            "assets": [
                {
                    "asset_ref": "workload:edge-gateway",
                    "type_code": "WORKLOAD",
                    "telemetry": {"service_name": "edge-gateway", "host_name": "node-01"},
                },
                {"asset_ref": "workload:unmapped", "type_code": "WORKLOAD"},
            ],
            "edges": [
                {
                    "src_asset_ref": "workload:edge-gateway",
                    "dst_asset_ref": "workload:edge-worker",
                    "kind": "depends_on",
                }
            ],
            "alerts": [],
            "window": {"start": "2026-12-12T09:45:00Z", "end": "2026-12-12T10:00:00Z"},
        }
    )


def _settings(defs_dir=None, schemas_dir=None) -> AgentSettings:
    base = AgentSettings.from_env()
    return base


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "age_s,expected_status",
    [(89.0, "ok"), (91.0, "stale"), (None, "missing_data")],
)
async def test_health_staleness_thresholds(age_s, expected_status):
    now = 1_765_536_000.0

    def handler(request: httpx.Request) -> httpx.Response:
        if age_s is None:
            return httpx.Response(200, json={"status": "success", "data": {"result": []}})
        sample_ts = now - age_s
        return httpx.Response(
            200,
            json={"status": "success", "data": {"result": [{"value": [now, str(sample_ts)]}]}},
        )

    reg = ToolRegistry()
    reg.register(GET_ASSET_HEALTH_SPEC)
    http = ReadOnlyHttpClient(["http://prometheus:9090"], transport=httpx.MockTransport(handler))
    try:
        tctx = ToolContext(
            investigation_ctx=_sample_context(),
            settings=_settings(),
            http_client=http,
            budget=ToolBudget(),
            now_epoch=lambda: now,
        )
        env = await reg.invoke(tctx, "get_asset_health", {"asset_ref": "workload:edge-gateway"})
        assert env.coverage.status == expected_status
        assert env.query_ref in tctx.recorded_query_refs

        unmapped = await reg.invoke(tctx, "get_asset_health", {"asset_ref": "workload:unmapped"})
        assert unmapped.coverage.status == "missing_data"
    finally:
        await http.aclose()


@pytest.mark.asyncio
async def test_context_tools_and_query_metrics():
    now = 1_765_536_000.0

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": {
                    "result": [
                        {
                            "metric": {"service": "edge-gateway", "host_name": "node-01"},
                            "values": [[now - 30, "12.5"], [now - 15, "48.0"]],
                        }
                    ]
                },
            },
        )

    reg = ToolRegistry()
    reg.register(GET_INCIDENT_SPEC)
    reg.register(GET_ASSET_GRAPH_SPEC)
    reg.register(QUERY_METRICS_SPEC)
    http = ReadOnlyHttpClient(["http://prometheus:9090"], transport=httpx.MockTransport(handler))
    try:
        tctx = ToolContext(
            investigation_ctx=_sample_context(),
            settings=_settings(),
            http_client=http,
            budget=ToolBudget(),
            now_epoch=lambda: now,
        )
        inc = await reg.invoke(tctx, "get_incident", {"incident_id": "inc-1"})
        assert inc.coverage.status == "ok"
        assert inc.data["root_asset_ref"] == "workload:edge-gateway"

        graph = await reg.invoke(tctx, "get_asset_graph", {"asset_ref": "workload:edge-gateway", "depth": 1})
        assert len(graph.data["edges"]) == 1

        met = await reg.invoke(
            tctx,
            "query_metrics",
            {
                "asset_ref": "workload:edge-gateway",
                "metric_id": "service.red.latency_p95_ms",
                "start": "2026-12-12T09:45:00Z",
                "end": "2026-12-12T10:00:00Z",
            },
        )
        assert met.coverage.status == "ok"
        assert met.data["latest"] == 48.0

        bad_met = await reg.invoke(
            tctx,
            "query_metrics",
            {
                "asset_ref": "workload:edge-gateway",
                "metric_id": "nonexistent.metric",
                "start": "2026-12-12T09:45:00Z",
                "end": "2026-12-12T10:00:00Z",
            },
        )
        assert bad_met.coverage.status == "missing_data"
    finally:
        await http.aclose()
