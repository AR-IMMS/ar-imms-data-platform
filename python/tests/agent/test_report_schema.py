from __future__ import annotations

import hashlib
from pathlib import Path

import httpx
import pytest

from arimms_dp.agent.config import AgentSettings
from arimms_dp.agent.contracts import InvestigationContext
from arimms_dp.agent.llm import DeterministicLlmProvider
from arimms_dp.agent.pipeline import run_investigation
from arimms_dp.agent.schema_validation import validate_investigation_report


@pytest.mark.asyncio
async def test_orchestrator_output_matches_vendored_schema():
    now = 1_765_536_000.0
    ctx = InvestigationContext.model_validate(
        {
            "investigation_id": "inv-schema-1",
            "incident_id": "inc-schema-1",
            "title": "OOMKill exit code 137 on edge-worker",
            "severity": "CRITICAL",
            "status": "INVESTIGATING",
            "root_asset_ref": "workload:edge-worker",
            "asset_refs": ["workload:edge-worker"],
            "blast_radius_asset_refs": ["workload:edge-worker"],
            "graph_version": "agv1_schema",
            "assets": [
                {"asset_ref": "workload:edge-worker", "type_code": "WORKLOAD", "telemetry": {"service_name": "edge-worker"}}
            ],
            "edges": [],
            "alerts": [{"rule_uid": "oom-exit-137", "asset_ref": "workload:edge-worker", "severity": "CRITICAL"}],
            "window": {"start": "2026-12-12T09:45:00Z", "end": "2026-12-12T10:00:00Z"},
        }
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if "/api/v1/query_range" in str(request.url):
            vals = [[now - 300 + 15 * i, "20.0"] for i in range(20)]
            return httpx.Response(200, json={"status": "success", "data": {"result": [{"metric": {"service": "edge-worker"}, "values": vals}]}})
        if "/api/v1/query" in str(request.url):
            return httpx.Response(200, json={"status": "success", "data": {"result": [{"value": [now, str(now - 5)]}]}})
        return httpx.Response(404)

    settings = AgentSettings.from_env()
    report = await run_investigation(
        ctx,
        settings,
        llm_port=DeterministicLlmProvider(),
        transport=httpx.MockTransport(handler),
        now_epoch=lambda: now,
    )
    validate_investigation_report(report.model_dump(), settings.schemas_dir)
    assert report.checklist_draft[0].runbook_ref == "rb-oom-exit-137"


def test_vendored_toolset_schema_parity_with_shared_docs():
    settings = AgentSettings.from_env()
    vendored = settings.schemas_dir / "ai-sre" / "readonly-toolset-v1.schema.json"
    sibling = settings.schemas_dir.parent.parent / "shared-docs" / "contracts" / "ai-sre" / "readonly-toolset-v1.schema.json"
    if not sibling.is_file():
        pytest.skip("shared-docs sibling repo not present")
    h1 = hashlib.sha256(vendored.read_bytes()).hexdigest()
    h2 = hashlib.sha256(sibling.read_bytes()).hexdigest()
    assert h1 == h2
