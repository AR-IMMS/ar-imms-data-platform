from __future__ import annotations

import json

import httpx
import pytest

from arimms_dp.agent.config import AgentSettings
from arimms_dp.agent.contracts import InvestigationContext
from arimms_dp.agent.llm import LlmToolCall, LlmTurn, ScriptedLlmProvider
from arimms_dp.agent.pipeline import run_investigation


def _ctx() -> InvestigationContext:
    return InvestigationContext.model_validate(
        {
            "investigation_id": "inv-loop-1",
            "incident_id": "inc-loop-1",
            "title": "Latency spike on edge-worker",
            "severity": "CRITICAL",
            "status": "INVESTIGATING",
            "root_asset_ref": "workload:edge-worker",
            "asset_refs": ["workload:edge-worker"],
            "blast_radius_asset_refs": ["workload:edge-worker"],
            "graph_version": "agv1_test",
            "assets": [
                {
                    "asset_ref": "workload:edge-worker",
                    "type_code": "WORKLOAD",
                    "telemetry": {"service_name": "edge-worker"},
                }
            ],
            "edges": [],
            "alerts": [{"rule_uid": "cpu-stress-latency", "asset_ref": "workload:edge-worker", "severity": "CRITICAL"}],
            "window": {"start": "2026-12-12T09:45:00Z", "end": "2026-12-12T10:00:00Z"},
        }
    )


def _mock_transport(now: float) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "/api/v1/query_range" in url:
            vals = [[now - 300 + 15 * i, "15.0" if i < 12 else "120.0"] for i in range(20)]
            return httpx.Response(200, json={"status": "success", "data": {"result": [{"metric": {"service": "edge-worker"}, "values": vals}]}})
        if "/api/v1/query" in url:
            return httpx.Response(200, json={"status": "success", "data": {"result": [{"value": [now, str(now - 5)]}]}})
        return httpx.Response(404)

    return httpx.MockTransport(handler)


@pytest.mark.asyncio
async def test_investigator_drops_hallucinated_evidence_and_out_of_subgraph_assets():
    now = 1_765_536_000.0
    fake_json = json.dumps(
        {
            "hypotheses": [
                {
                    "root_asset_ref": "workload:nonexistent-service",
                    "confidence": 0.99,
                    "summary": "Out of subgraph hallucination",
                    "evidence_refs": ["get_rca_ranking:fake123"],
                },
                {
                    "root_asset_ref": "workload:edge-worker",
                    "confidence": 0.88,
                    "summary": "Valid asset but hallucinated query_ref",
                    "evidence_refs": ["query_metrics:never_called_ref"],
                },
            ],
            "symptoms": ["latency spike"],
        }
    )
    llm = ScriptedLlmProvider([LlmTurn(final_text=fake_json, prompt_tokens=100, completion_tokens=40)])
    report = await run_investigation(
        _ctx(),
        AgentSettings.from_env(),
        llm_port=llm,
        transport=_mock_transport(now),
        now_epoch=lambda: now,
    )
    # Hallucinated hypotheses dropped -> deterministic RCA fallback used
    assert len(report.hypotheses) >= 1
    assert report.hypotheses[0].root_asset_ref == "workload:edge-worker"
    assert all(not r.startswith("query_metrics:never") for r in report.hypotheses[0].evidence_refs)
    assert report.cost.tool_calls <= 12
    assert report.checklist_draft


@pytest.mark.asyncio
async def test_investigator_enforces_stage2_call_limit_and_reserves_stage3_budget():
    now = 1_765_536_000.0
    spam_turns = [
        LlmTurn(
            tool_calls=[
                LlmToolCall(
                    tool_name="get_recent_changes",
                    args={"asset_ref": "workload:edge-worker", "window_minutes": 60 + i},
                )
            ]
        )
        for i in range(10)
    ]
    llm = ScriptedLlmProvider(spam_turns)
    report = await run_investigation(
        _ctx(),
        AgentSettings.from_env(),
        llm_port=llm,
        transport=_mock_transport(now),
        now_epoch=lambda: now,
    )
    # 4 (Stage 1) + 7 (Stage 2 cap) + 1 (Stage 3 BM25) = 12 max
    assert report.cost.tool_calls <= 12
    assert len(report.checklist_draft) > 0
