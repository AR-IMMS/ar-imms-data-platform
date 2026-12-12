from __future__ import annotations

import asyncio
from dataclasses import replace

import httpx
import pytest

from arimms_dp.agent.app import create_app
from arimms_dp.agent.config import AgentSettings
from arimms_dp.agent.llm import DeterministicLlmProvider


def _payload(inv_id: str = "inv-api-1") -> dict:
    return {
        "investigation_id": inv_id,
        "incident_id": "inc-api-1",
        "title": "CPU contention causing latency spike",
        "severity": "HIGH",
        "status": "INVESTIGATING",
        "root_asset_ref": "workload:edge-worker",
        "asset_refs": ["workload:edge-worker"],
        "blast_radius_asset_refs": ["workload:edge-worker"],
        "graph_version": "agv1_api",
        "assets": [
            {"asset_ref": "workload:edge-worker", "type_code": "WORKLOAD", "telemetry": {"service_name": "edge-worker"}}
        ],
        "edges": [],
        "alerts": [{"rule_uid": "cpu-stress-latency", "asset_ref": "workload:edge-worker", "severity": "HIGH"}],
        "window": {"start": "2026-12-12T09:45:00Z", "end": "2026-12-12T10:00:00Z"},
    }


@pytest.mark.asyncio
async def test_dispatch_auth_idempotency_and_core_callback():
    callbacks_seen = []

    def obs_handler(request: httpx.Request) -> httpx.Response:
        if "/api/v1/query_range" in str(request.url):
            return httpx.Response(200, json={"status": "success", "data": {"result": []}})
        if "/api/v1/query" in str(request.url):
            return httpx.Response(200, json={"status": "success", "data": {"result": []}})
        return httpx.Response(404)

    def cb_handler(request: httpx.Request) -> httpx.Response:
        callbacks_seen.append(
            {
                "url": str(request.url),
                "auth": request.headers.get("Authorization"),
                "body": request.content.decode("utf-8"),
            }
        )
        return httpx.Response(201, json={"data": {"status": "INVESTIGATING"}})

    base = AgentSettings.from_env()
    cfg = replace(
        base,
        sre_agent_dispatch_token="dispatch-secret-token-1234",
        monitoring_sre_agent_token="callback-secret-token-5678",
        core_callback_base_url="http://core-backend:8080",
    )
    app = create_app(
        settings=cfg,
        llm_port=DeterministicLlmProvider(),
        obs_transport=httpx.MockTransport(obs_handler),
        callback_transport=httpx.MockTransport(cb_handler),
    )

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        hz = await client.get("/healthz")
        assert hz.status_code == 200
        assert hz.json()["read_only"] is True

        unauth = await client.post("/v1/investigations", json=_payload())
        assert unauth.status_code == 401

        r1 = await client.post(
            "/v1/investigations",
            json=_payload("inv-api-1"),
            headers={"Authorization": "Bearer dispatch-secret-token-1234"},
        )
        assert r1.status_code == 202
        assert r1.json()["deduplicated"] is False

        r2 = await client.post(
            "/v1/investigations",
            json=_payload("inv-api-1"),
            headers={"Authorization": "Bearer dispatch-secret-token-1234"},
        )
        assert r2.status_code == 202
        assert r2.json()["deduplicated"] is True

        for _ in range(40):
            st = await client.get(
                "/v1/investigations/inv-api-1",
                headers={"Authorization": "Bearer dispatch-secret-token-1234"},
            )
            if st.json()["status"] == "COMPLETED":
                break
            await asyncio.sleep(0.05)

        assert st.json()["status"] == "COMPLETED"
        assert st.json()["report"]["investigation_id"] == "inv-api-1"
        assert len(callbacks_seen) == 1
        assert callbacks_seen[0]["url"] == "http://core-backend:8080/api/v1/incidents/inc-api-1/investigations"
        assert callbacks_seen[0]["auth"] == "Bearer callback-secret-token-5678"
