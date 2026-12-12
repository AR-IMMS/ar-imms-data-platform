from __future__ import annotations

import httpx
import pytest

from arimms_dp.agent.budget import ToolBudget
from arimms_dp.agent.config import AgentSettings
from arimms_dp.agent.contracts import InvestigationContext
from arimms_dp.agent.http_readonly import ReadOnlyHttpClient
from arimms_dp.agent.tools.base import ToolContext, ToolRegistry
from arimms_dp.agent.tools.changes import GET_RECENT_CHANGES_SPEC
from arimms_dp.agent.tools.logs import QUERY_LOGS_SPEC
from arimms_dp.agent.tools.similar import GET_SIMILAR_INCIDENTS_SPEC
from arimms_dp.agent.tools.templates import GET_LOG_TEMPLATES_SPEC
from arimms_dp.agent.tools.traces import QUERY_TRACES_SPEC


def _ctx() -> InvestigationContext:
    return InvestigationContext.model_validate(
        {
            "investigation_id": "inv-2",
            "incident_id": "inc-2",
            "title": "OOM on edge-worker",
            "severity": "CRITICAL",
            "status": "INVESTIGATING",
            "root_asset_ref": "workload:edge-worker",
            "asset_refs": ["workload:edge-worker"],
            "blast_radius_asset_refs": ["workload:edge-worker"],
            "assets": [
                {
                    "asset_ref": "workload:edge-worker",
                    "type_code": "WORKLOAD",
                    "telemetry": {"service_name": "edge-worker"},
                }
            ],
            "edges": [],
            "alerts": [],
            "window": {"start": "2026-12-12T09:45:00Z", "end": "2026-12-12T10:00:00Z"},
        }
    )


@pytest.mark.asyncio
async def test_logs_drain_traces_and_post_mvp_stubs():
    now = 1_765_536_000.0

    def handler(request: httpx.Request) -> httpx.Response:
        if "/loki/api/v1/query_range" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {
                        "result": [
                            {
                                "stream": {"service_name": "edge-worker"},
                                "values": [
                                    ["1765536000000000000", '{"msg": "connection refused from 10.0.0.5:8080"}'],
                                    ["1765535990000000000", '{"msg": "connection refused from 10.0.0.9:8080"}'],
                                ],
                            }
                        ]
                    },
                },
            )
        if "/api/search" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "traces": [
                        {
                            "traceID": "abc123",
                            "rootServiceName": "edge-worker",
                            "rootTraceName": "POST /process",
                            "durationMs": 420,
                            "startTimeUnixNano": "1765536000000000000",
                        }
                    ]
                },
            )
        return httpx.Response(404)

    reg = ToolRegistry()
    for s in (
        QUERY_LOGS_SPEC,
        GET_LOG_TEMPLATES_SPEC,
        QUERY_TRACES_SPEC,
        GET_RECENT_CHANGES_SPEC,
        GET_SIMILAR_INCIDENTS_SPEC,
    ):
        reg.register(s)

    http = ReadOnlyHttpClient(
        ["http://loki:3100", "http://tempo:3200"],
        transport=httpx.MockTransport(handler),
    )
    try:
        tctx = ToolContext(
            investigation_ctx=_ctx(),
            settings=AgentSettings.from_env(),
            http_client=http,
            budget=ToolBudget(),
            now_epoch=lambda: now,
        )
        logs_env = await reg.invoke(
            tctx,
            "query_logs",
            {"asset_ref": "workload:edge-worker", "start": "2026-12-12T09:45:00Z", "end": "2026-12-12T10:00:00Z"},
        )
        assert logs_env.coverage.status == "ok"
        assert logs_env.data["count"] == 2

        tpl_env = await reg.invoke(
            tctx,
            "get_log_templates",
            {"asset_ref": "workload:edge-worker", "window_minutes": 15},
        )
        assert tpl_env.coverage.status == "ok"
        assert tpl_env.data["templates"][0]["count"] == 2
        assert len(tpl_env.data["templates"][0]["template_id"]) == 12

        tr_env = await reg.invoke(
            tctx,
            "query_traces",
            {"service": "edge-worker", "start": "2026-12-12T09:45:00Z", "end": "2026-12-12T10:00:00Z", "status": "error"},
        )
        assert tr_env.coverage.status == "ok"
        assert tr_env.data["traces"][0]["trace_id"] == "abc123"

        chg = await reg.invoke(tctx, "get_recent_changes", {"asset_ref": "workload:edge-worker", "window_minutes": 60})
        sim = await reg.invoke(tctx, "get_similar_incidents", {"incident_id": "inc-2", "k": 3})
        assert chg.coverage.status == "missing_data"
        assert sim.coverage.status == "missing_data"
    finally:
        await http.aclose()
