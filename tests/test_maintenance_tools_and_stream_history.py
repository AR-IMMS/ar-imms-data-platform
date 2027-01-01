"""Tests for maintenance/scheduling SRE tools, Mermaid sanitizer, and stream history."""

from __future__ import annotations

from typing import Any

from fastapi.testclient import TestClient

from ai_runtime.app import create_app
from ai_runtime.harness.prompts import build_system_prompt, sanitize_mermaid_blocks
from ai_runtime.harness.registry import build_default_sre_tool_registry
from ai_runtime.harness.runner import SreAgentHarness
from contracts.v1 import (
    ChatRequestV1,
    LLMMessage,
    LLMResponse,
    LLMToolCall,
    LLMToolSpec,
    ToolContextV1,
)


class _FakeMaintenanceCoreClient:
    def __init__(self) -> None:
        self.uid = "3766e707-1235-42f1-ac15-0903ab9654b6"
        self.last_activities_kwargs: dict[str, Any] | None = None
        self.last_windows_kwargs: dict[str, Any] | None = None

    def search_assets(self, search: str, *, limit: int = 10) -> list[dict[str, Any]]:
        return [{"id": self.uid, "name": "LENOVO CHENIEE 01", "asset_ref": f"asset:{self.uid}"}]

    def get_asset(self, asset_id: str) -> dict[str, Any]:
        return {"data": {"id": self.uid, "name": "LENOVO CHENIEE 01"}}

    def list_maintenance_activities(self, **kwargs: Any) -> dict[str, Any]:
        self.last_activities_kwargs = kwargs
        return {
            "data": [
                {
                    "activity_id": "act-101",
                    "title": "Restart postgres primary",
                    "status": "COMPLETED",
                    "asset_ids": [self.uid],
                }
            ]
        }

    def list_scheduling_windows(self, **kwargs: Any) -> dict[str, Any]:
        self.last_windows_kwargs = kwargs
        return {
            "data": [
                {
                    "window_id": "win-202",
                    "title": "Rack A1 firmware patch",
                    "status": "SCHEDULED",
                }
            ]
        }

    def list_change_freezes(self, **kwargs: Any) -> dict[str, Any]:
        return {
            "data": [
                {
                    "freeze_id": "frz-1",
                    "title": "Peak traffic freeze",
                    "status": "ACTIVE",
                }
            ]
        }


class _CapturingLLM:
    provider_name = "mock"
    model_name = "mock-1"

    def __init__(self, calls: list[LLMToolCall], answer: str) -> None:
        self._calls = calls
        self._answer = answer
        self.seen_messages: list[list[LLMMessage]] = []

    def generate_with_tools(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[LLMToolSpec] | None = None,
    ) -> LLMResponse:
        self.seen_messages.append(list(messages))
        if len(self.seen_messages) == 1 and self._calls:
            return LLMResponse(
                content="",
                tool_calls=self._calls,
                finish_reason="tool_calls",
                model=self.model_name,
                provider=self.provider_name,
            )
        return LLMResponse(
            content=self._answer,
            tool_calls=[],
            finish_reason="stop",
            model=self.model_name,
            provider=self.provider_name,
        )


def test_maintenance_and_scheduling_tools_emit_bounded_queries_and_citations() -> None:
    core = _FakeMaintenanceCoreClient()
    reg = build_default_sre_tool_registry(core_client=core)  # type: ignore[arg-type]
    llm = _CapturingLLM(
        calls=[
            LLMToolCall(
                call_id="m1",
                name="list_maintenance_activities",
                arguments={"asset_ref": "Chennie"},
            ),
            LLMToolCall(
                call_id="m2",
                name="list_maintenance_windows",
                arguments={"asset_ref": "Chennie"},
            ),
        ],
        answer="```mermaid\nflowchart TD\nA[Alert] --> B{Kiểm tra (Confirm)}\n```",
    )
    events: list[tuple[str, dict[str, Any]]] = []
    harness = SreAgentHarness(reg, llm=llm)
    resp = harness.run_chat(
        ChatRequestV1(
            run_id="run-mnt-1",
            session_id="sess-mnt-1",
            message="Vẽ sơ đồ bảo trì gần đây của node Chennie",
            actor_id="u1",
            actor_role="OPERATOR",
            allowed_permissions=["maintenance:read", "scheduling:read"],
        ),
        on_event=lambda ev: events.append((ev.event, ev.payload)),
    )

    assert core.last_activities_kwargs is not None
    assert core.last_activities_kwargs["lookback_days"] == 30
    assert core.last_activities_kwargs["page_size"] == 10
    assert core.last_windows_kwargs is not None
    assert core.last_windows_kwargs["page_size"] == 10

    sources = {c.get("source") for c in resp.citations}
    assert "maintenance" in sources
    assert "scheduling" in sources
    assert 'B{"Kiểm tra (Confirm)"}' in resp.answer

    tool_summaries = [p.get("result_summary") for t, p in events if t == "tool_end"]
    assert any("hoạt động bảo trì" in str(s) for s in tool_summaries)
    assert any("cửa sổ bảo trì" in str(s) for s in tool_summaries)


def test_prompts_only_include_mermaid_rule_when_requested_and_sanitizer_is_idempotent() -> None:
    ctx = ToolContextV1(run_id="r1", actor_id="u1", actor_role="OPERATOR", deadline_ts=9999999999.0)
    plain = build_system_prompt("incident_history", ctx, "Kiểm tra sự cố node Chennie")
    assert "Mermaid" not in plain

    with_diagram = build_system_prompt("general_qa", ctx, "Vẽ sơ đồ Mermaid quy trình triage")
    assert "Mermaid" in with_diagram

    raw = '```mermaid\nflowchart TD\nA[Start] --> E{Kiểm Tra (Confirm)}\nF["Already (Quoted)"]\n```'
    once = sanitize_mermaid_blocks(raw)
    twice = sanitize_mermaid_blocks(once)
    assert 'E{"Kiểm Tra (Confirm)"}' in once
    assert 'F["Already (Quoted)"]' in once
    assert once == twice


def test_stream_endpoint_forwards_multi_turn_history(monkeypatch: Any) -> None:
    monkeypatch.setenv("SRE_AGENT_DISPATCH_TOKEN", "tok-test")
    llm = _CapturingLLM(calls=[], answer="Tiếp nối câu trước: node thứ 2 đang ổn định.")
    app = create_app(llm=llm)
    client = TestClient(app)
    res = client.post(
        "/v1/chat/stream",
        headers={"Authorization": "Bearer tok-test"},
        json={
            "run_id": "run-hist-1",
            "session_id": "sess-hist-1",
            "message": "Còn node thứ 2 thì sao?",
            "actor_id": "u1",
            "actor_role": "IT_ADMIN",
            "history": [
                {"role": "user", "content": "Kiểm tra node Chennie"},
                {"role": "assistant", "content": "Node Chennie đang CPU cao."},
            ],
        },
    )
    assert res.status_code == 200
    assert "answer.final" in res.text
    seen = llm.seen_messages[0]
    assert any(m.role == "user" and "Chennie" in m.content for m in seen)
    assert any(m.role == "assistant" and "CPU cao" in m.content for m in seen)
