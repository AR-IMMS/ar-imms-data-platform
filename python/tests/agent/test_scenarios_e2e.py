from __future__ import annotations

import httpx
import pytest

from arimms_dp.agent.config import AgentSettings
from arimms_dp.agent.contracts import InvestigationContext
from arimms_dp.agent.llm import DeterministicLlmProvider
from arimms_dp.agent.pipeline import run_investigation
from arimms_dp.agent.schema_validation import validate_investigation_report


def _build_ctx(
    inv_id: str,
    title: str,
    root_hint: str,
    rule_uid: str,
    assets: list[dict],
    edges: list[dict],
) -> InvestigationContext:
    return InvestigationContext.model_validate(
        {
            "investigation_id": inv_id,
            "incident_id": f"inc-{inv_id}",
            "title": title,
            "severity": "CRITICAL",
            "status": "INVESTIGATING",
            "root_asset_ref": root_hint,
            "asset_refs": [a["asset_ref"] for a in assets],
            "blast_radius_asset_refs": [a["asset_ref"] for a in assets],
            "graph_version": "agv1_scenario",
            "assets": assets,
            "edges": edges,
            "alerts": [{"rule_uid": rule_uid, "asset_ref": root_hint, "severity": "CRITICAL", "starts_at": "2026-12-12T09:56:00Z"}],
            "window": {"start": "2026-12-12T09:45:00Z", "end": "2026-12-12T10:00:00Z"},
        }
    )


@pytest.mark.asyncio
async def test_scenario_1_dependency_outage():
    now = 1_765_536_000.0
    grid = [now - 600 + 15 * i for i in range(40)]

    def handler(request: httpx.Request) -> httpx.Response:
        if "/api/v1/query_range" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {
                        "result": [
                            {"metric": {"service": "edge-gateway"}, "values": [[t, "12.0" if i < 24 else "30.0"] for i, t in enumerate(grid)]},
                            {"metric": {"service": "edge-worker"}, "values": [[t, "10.0" if i < 24 else "280.0"] for i, t in enumerate(grid)]},
                        ]
                    },
                },
            )
        if "/api/v1/query" in str(request.url):
            return httpx.Response(200, json={"status": "success", "data": {"result": [{"value": [now, str(now - 5)]}]}})
        return httpx.Response(404)

    ctx = _build_ctx(
        "scn-dep-1",
        "Downstream dependency outage 502 connection refused from edge-worker",
        "workload:edge-gateway",
        "dependency-outage-5xx",
        assets=[
            {"asset_ref": "workload:edge-gateway", "type_code": "WORKLOAD", "telemetry": {"service_name": "edge-gateway"}},
            {"asset_ref": "workload:edge-worker", "type_code": "WORKLOAD", "telemetry": {"service_name": "edge-worker"}},
        ],
        edges=[{"src_asset_ref": "workload:edge-gateway", "dst_asset_ref": "workload:edge-worker", "kind": "depends_on"}],
    )
    settings = AgentSettings.from_env()
    rep = await run_investigation(ctx, settings, llm_port=DeterministicLlmProvider(), transport=httpx.MockTransport(handler), now_epoch=lambda: now)
    validate_investigation_report(rep.model_dump(), settings.schemas_dir)
    assert rep.hypotheses[0].root_asset_ref == "workload:edge-worker"
    assert rep.checklist_draft[0].runbook_ref == "rb-dependency-outage"


@pytest.mark.asyncio
async def test_scenario_2_oom_exit_137():
    now = 1_765_536_000.0
    grid = [now - 600 + 15 * i for i in range(40)]

    def handler(request: httpx.Request) -> httpx.Response:
        if "/api/v1/query_range" in str(request.url):
            return httpx.Response(
                200,
                json={"status": "success", "data": {"result": [{"metric": {"service": "edge-worker"}, "values": [[t, "0.4" if i < 24 else "0.99"] for i, t in enumerate(grid)]}]}},
            )
        if "/api/v1/query" in str(request.url):
            return httpx.Response(200, json={"status": "success", "data": {"result": [{"value": [now, str(now - 5)]}]}})
        return httpx.Response(404)

    ctx = _build_ctx(
        "scn-oom-1",
        "OOMKill container exited with exit code 137 out of memory",
        "workload:edge-worker",
        "oomkill-exit-137",
        assets=[{"asset_ref": "workload:edge-worker", "type_code": "WORKLOAD", "telemetry": {"service_name": "edge-worker"}}],
        edges=[],
    )
    settings = AgentSettings.from_env()
    rep = await run_investigation(ctx, settings, llm_port=DeterministicLlmProvider(), transport=httpx.MockTransport(handler), now_epoch=lambda: now)
    validate_investigation_report(rep.model_dump(), settings.schemas_dir)
    assert rep.hypotheses[0].root_asset_ref == "workload:edge-worker"
    assert rep.checklist_draft[0].runbook_ref == "rb-oom-exit-137"


@pytest.mark.asyncio
async def test_scenario_3_cpu_stress_latency():
    now = 1_765_536_000.0
    grid = [now - 600 + 15 * i for i in range(40)]

    def handler(request: httpx.Request) -> httpx.Response:
        if "/api/v1/query_range" in str(request.url):
            return httpx.Response(
                200,
                json={"status": "success", "data": {"result": [{"metric": {"service": "edge-gateway"}, "values": [[t, "15.0" if i < 24 else "420.0"] for i, t in enumerate(grid)]}]}},
            )
        if "/api/v1/query" in str(request.url):
            return httpx.Response(200, json={"status": "success", "data": {"result": [{"value": [now, str(now - 5)]}]}})
        return httpx.Response(404)

    ctx = _build_ctx(
        "scn-cpu-1",
        "High CPU saturation causing p95 latency spike",
        "workload:edge-gateway",
        "high-cpu-p95-latency",
        assets=[{"asset_ref": "workload:edge-gateway", "type_code": "WORKLOAD", "telemetry": {"service_name": "edge-gateway"}}],
        edges=[],
    )
    settings = AgentSettings.from_env()
    rep = await run_investigation(ctx, settings, llm_port=DeterministicLlmProvider(), transport=httpx.MockTransport(handler), now_epoch=lambda: now)
    validate_investigation_report(rep.model_dump(), settings.schemas_dir)
    assert rep.hypotheses[0].root_asset_ref == "workload:edge-gateway"
    assert rep.checklist_draft[0].runbook_ref == "rb-cpu-stress-latency"


@pytest.mark.asyncio
async def test_scenario_4_stale_missing_telemetry():
    now = 1_765_536_000.0

    def handler(request: httpx.Request) -> httpx.Response:
        if "/api/v1/query_range" in str(request.url):
            return httpx.Response(200, json={"status": "success", "data": {"result": []}})
        if "/api/v1/query" in str(request.url):
            # Last sample is 145 seconds old (> 90s stale threshold)
            return httpx.Response(200, json={"status": "success", "data": {"result": [{"value": [now, str(now - 145)]}]}})
        return httpx.Response(404)

    ctx = _build_ctx(
        "scn-stale-1",
        "Telemetry scrape gap and node exporter missing samples",
        "node:node-sim-02",
        "telemetry-scrape-gap",
        assets=[{"asset_ref": "node:node-sim-02", "type_code": "NODE", "telemetry": {"host_name": "node-sim-02"}}],
        edges=[],
    )
    settings = AgentSettings.from_env()
    rep = await run_investigation(ctx, settings, llm_port=DeterministicLlmProvider(), transport=httpx.MockTransport(handler), now_epoch=lambda: now)
    validate_investigation_report(rep.model_dump(), settings.schemas_dir)
    assert any(m.asset_ref == "node:node-sim-02" and m.status == "stale" and (m.staleness_s or 0) > 90 for m in rep.missing_data)
    assert rep.checklist_draft[0].runbook_ref == "rb-stale-missing-telemetry"
