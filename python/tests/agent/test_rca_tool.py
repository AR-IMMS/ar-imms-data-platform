from __future__ import annotations

import httpx
import pytest

from arimms_dp.agent.budget import ToolBudget
from arimms_dp.agent.config import AgentSettings
from arimms_dp.agent.contracts import InvestigationContext
from arimms_dp.agent.http_readonly import ReadOnlyHttpClient
from arimms_dp.agent.tools.anomaly import GET_ANOMALY_SCORES_SPEC
from arimms_dp.agent.tools.base import ToolContext, ToolRegistry
from arimms_dp.agent.tools.rca import GET_RCA_RANKING_SPEC


@pytest.mark.asyncio
async def test_rca_ranking_identifies_dependency_root_asset_ref():
    now = 1_765_536_000.0
    # Caller edge-gateway has normal-to-mild elevation, callee edge-worker has massive latency/error jump.
    ts_grid = [now - 600 + 15 * i for i in range(40)]

    def make_vals(spike_val: float):
        return [[t, "10.0" if i < 24 else str(spike_val)] for i, t in enumerate(ts_grid)]

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": {
                    "result": [
                        {"metric": {"service": "edge-gateway"}, "values": make_vals(40.0)},
                        {"metric": {"service": "edge-worker"}, "values": make_vals(250.0)},
                    ]
                },
            },
        )

    ctx = InvestigationContext.model_validate(
        {
            "investigation_id": "inv-rca-1",
            "incident_id": "inc-rca-1",
            "title": "Cascading latency",
            "severity": "CRITICAL",
            "status": "INVESTIGATING",
            "asset_refs": ["workload:edge-gateway", "workload:edge-worker"],
            "blast_radius_asset_refs": ["workload:edge-gateway", "workload:edge-worker"],
            "assets": [
                {"asset_ref": "workload:edge-gateway", "telemetry": {"service_name": "edge-gateway"}},
                {"asset_ref": "workload:edge-worker", "telemetry": {"service_name": "edge-worker"}},
            ],
            "edges": [
                {
                    "src_asset_ref": "workload:edge-gateway",
                    "dst_asset_ref": "workload:edge-worker",
                    "kind": "depends_on",
                }
            ],
            "alerts": [
                {
                    "asset_ref": "workload:edge-gateway",
                    "severity": "MEDIUM",
                    "starts_at": "2026-12-12T09:56:00Z",
                },
                {
                    "asset_ref": "workload:edge-worker",
                    "severity": "CRITICAL",
                    "starts_at": "2026-12-12T09:56:00Z",
                },
            ],
            "window": {"start": "2026-12-12T09:45:00Z", "end": "2026-12-12T10:00:00Z"},
        }
    )

    reg = ToolRegistry()
    reg.register(GET_ANOMALY_SCORES_SPEC)
    reg.register(GET_RCA_RANKING_SPEC)
    http = ReadOnlyHttpClient(["http://prometheus:9090"], transport=httpx.MockTransport(handler))
    try:
        tctx = ToolContext(
            investigation_ctx=ctx,
            settings=AgentSettings.from_env(),
            http_client=http,
            budget=ToolBudget(),
            now_epoch=lambda: now,
        )
        scores_env = await reg.invoke(
            tctx,
            "get_anomaly_scores",
            {"asset_refs": ["workload:edge-gateway", "workload:edge-worker"], "window_minutes": 15},
        )
        assert scores_env.coverage.status == "ok"
        assert scores_env.data["scores"]["workload:edge-worker"]["peak_score"] > scores_env.data["scores"]["workload:edge-gateway"]["peak_score"]

        rca_env = await reg.invoke(
            tctx,
            "get_rca_ranking",
            {"incident_id": "inc-rca-1", "method": "topology_pagerank"},
        )
        assert rca_env.coverage.status == "ok"
        ranking = rca_env.data["ranking"]
        assert ranking[0]["asset_ref"] == "workload:edge-worker"
        assert all(":" in item["asset_ref"] for item in ranking)
    finally:
        await http.aclose()
