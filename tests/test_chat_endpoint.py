"""Unit tests for POST /v1/chat (sync + async 202 callbacks) and GET /metrics."""

from __future__ import annotations

import json
from typing import Any

import pytest
from fastapi.testclient import TestClient

from ai_runtime import app as app_mod
from ai_runtime.app import create_app
from ai_runtime.harness import ToolRegistry
from contracts.common import EvidenceRef
from contracts.v1 import ToolResultV1
from knowledge.feedback_consumer import InMemoryDriftStore


class _OkResp:
    status = 200

    def __enter__(self) -> _OkResp:
        return self

    def __exit__(self, *args: object) -> bool:
        return False


def _make_registry() -> ToolRegistry:
    reg = ToolRegistry()
    reg.register(
        name="list_node_incidents",
        description="List node incidents",
        parameters_json_schema={"type": "object"},
        handler=lambda args, ctx: ToolResultV1(
            call_id="",
            tool_name="list_node_incidents",
            ok=True,
            data={"incidents": [{"incident_id": "inc-demo-1", "severity": "HIGH"}]},
            evidence_refs=[EvidenceRef(source="core_api", query_ref="GET /api/v1/incidents")],
        ),
    )
    return reg


def test_chat_sync_and_async_callbacks(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SRE_AGENT_DISPATCH_TOKEN", "chat-tok")
    monkeypatch.setenv("CORE_CALLBACK_BASE_URL", "http://core:8080")
    monkeypatch.delenv("LLM_PROVIDER", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)

    posted: list[dict[str, Any]] = []

    def _fake_urlopen(req: Any, timeout: float = 0) -> _OkResp:
        _ = timeout
        posted.append(json.loads(req.data.decode("utf-8")))
        return _OkResp()

    monkeypatch.setattr(app_mod, "urlopen", _fake_urlopen)

    client = TestClient(create_app(tool_registry=_make_registry()))
    headers = {"Authorization": "Bearer chat-tok"}

    sync_res = client.post(
        "/v1/chat?sync=true",
        headers=headers,
        json={
            "run_id": "run-sync-1",
            "session_id": "sess-1",
            "message": "node:node-a có incident gì trong 30d qua?",
        },
    )
    assert sync_res.status_code == 200
    body = sync_res.json()
    assert body["detected_intent"] == "incident_history"
    assert "inc-demo-1" in body["answer"]

    async_res = client.post(
        "/v1/chat",
        headers=headers,
        json={
            "run_id": "run-async-1",
            "session_id": "sess-1",
            "message": "node:node-a có incident gì trong 30d qua?",
            "event_callback_url": "http://core:8080/api/v1/ai/runs/run-async-1/events",
        },
    )
    assert async_res.status_code == 202
    assert async_res.json()["accepted"] is True
    event_names = [p["event"] for p in posted]
    assert "run_start" in event_names
    assert "answer.final" in event_names
    final_evt = next(p for p in posted if p["event"] == "answer.final")
    assert final_evt["payload"]["run_id"] == "run-async-1"


def test_metrics_endpoint_exposes_drift_counters() -> None:
    drift = InMemoryDriftStore()
    drift.record(label="accurate", verified=True, indexed=True, incident_id="inc-1")
    client = TestClient(create_app(drift_store=drift))
    res = client.get("/metrics")
    assert res.status_code == 200
    assert 'arimms_ai_feedback_total{label="accurate"} 1' in res.text
    assert "arimms_ai_feedback_indexed_total 1" in res.text


def _parse_sse_frames(raw_text: str) -> list[tuple[str, dict[str, Any]]]:
    frames: list[tuple[str, dict[str, Any]]] = []
    for block in raw_text.split("\n\n"):
        event_name = ""
        data_lines: list[str] = []
        for line in block.splitlines():
            if line.startswith("event:"):
                event_name = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].lstrip(" "))
        if event_name and data_lines:
            frames.append((event_name, json.loads("\n".join(data_lines))))
    return frames


def test_chat_stream_sse_auth_and_frames(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SRE_AGENT_DISPATCH_TOKEN", "stream-tok")
    monkeypatch.delenv("LLM_PROVIDER", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)

    client = TestClient(create_app(tool_registry=_make_registry()))
    unauth = client.post(
        "/v1/chat/stream",
        json={"run_id": "r1", "session_id": "s1", "message": "hello"},
    )
    assert unauth.status_code == 401

    res = client.post(
        "/v1/chat/stream",
        headers={"Authorization": "Bearer stream-tok"},
        json={
            "run_id": "run-stream-1",
            "session_id": "sess-stream-1",
            "message": "node:node-a có incident gì trong 30d qua?",
        },
    )
    assert res.status_code == 200
    assert res.headers["content-type"].startswith("text/event-stream")
    assert res.headers["x-accel-buffering"] == "no"
    assert "no-cache" in res.headers["cache-control"]

    frames = _parse_sse_frames(res.text)
    names = [name for name, _ in frames]
    assert "run_start" in names
    assert "tool_start" in names
    assert "tool_end" in names
    assert "answer.delta" in names
    assert names[-1] == "answer.final"
    t_start = next(data for name, data in frames if name == "tool_start")
    t_end = next(data for name, data in frames if name == "tool_end")
    assert t_start["payload"]["call_id"] == t_end["payload"]["call_id"]
    assert "Tìm thấy 1 sự cố" in t_end["payload"]["result_summary"]
    final_data = frames[-1][1]
    assert final_data["payload"]["run_id"] == "run-stream-1"
    assert "inc-demo-1" in final_data["payload"]["answer"]


def test_chat_stream_emits_run_failed_on_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SRE_AGENT_DISPATCH_TOKEN", "stream-tok")
    client = TestClient(create_app(tool_registry=_make_registry()))

    def _boom(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("boom-stream")

    from ai_runtime.harness import SreAgentHarness

    monkeypatch.setattr(SreAgentHarness, "run_chat", _boom)
    res = client.post(
        "/v1/chat/stream",
        headers={"Authorization": "Bearer stream-tok"},
        json={"run_id": "r-fail", "session_id": "s-fail", "message": "hi"},
    )
    assert res.status_code == 200
    frames = _parse_sse_frames(res.text)
    assert frames[-1][0] == "run.failed"
    assert "boom-stream" in frames[-1][1]["payload"]["error"]


def test_chat_stream_503_when_token_unconfigured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SRE_AGENT_DISPATCH_TOKEN", raising=False)
    monkeypatch.delenv("SRE_AGENT_ALLOW_UNAUTHENTICATED_DEV", raising=False)
    client = TestClient(create_app(tool_registry=_make_registry()))
    res = client.post(
        "/v1/chat/stream",
        json={"run_id": "r-503", "session_id": "s-503", "message": "hi"},
    )
    assert res.status_code == 503
