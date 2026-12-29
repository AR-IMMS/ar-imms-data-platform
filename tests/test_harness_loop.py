"""Unit tests for Codex/Oh My Pi-inspired read-only SRE Agent Harness."""

from __future__ import annotations

from typing import Any

from ai_runtime.harness import SreAgentHarness, ToolRegistry, classify_intent, redact_secrets
from contracts.common import EvidenceRef
from contracts.v1 import (
    ChatRequestV1,
    HarnessEventV1,
    InvestigationBudgetV1,
    LLMMessage,
    LLMResponse,
    LLMToolCall,
    LLMToolSpec,
    LLMUsage,
    ToolPolicyV1,
    ToolResultV1,
)


class _ScriptedLLM:
    provider_name = "scripted"
    model_name = "s-1"

    def __init__(self, responses: list[LLMResponse]) -> None:
        self._responses = list(responses)
        self.seen_messages: list[list[LLMMessage]] = []

    def generate_structured(self, messages: list[LLMMessage], **kwargs: Any) -> LLMResponse:
        raise NotImplementedError

    def generate_with_tools(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[LLMToolSpec],
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> LLMResponse:
        _ = (tools, temperature, max_tokens)
        self.seen_messages.append(list(messages))
        return self._responses.pop(0)


def test_classify_intent_vietnamese_and_english() -> None:
    assert classify_intent("Hãy kiểm tra giúp tôi node A đang có incident gì trong 30d qua") == "incident_history"
    assert classify_intent("Hãy điều tra sự cố node B và giải thích tại sao") == "incident_investigation"
    assert classify_intent("Kiểm tra nhiệt độ và CPU của node:node-01") == "metric_health_check"
    assert classify_intent("Xem runbook cách xử lý OOMKilled trên postgres") == "runbook_guidance"
    assert classify_intent("Nếu node:node-01 chết thì ảnh hưởng blast radius gì?") == "topology_impact"


def test_hooks_redact_truncate_enforce_scope_and_cap() -> None:
    reg = ToolRegistry()
    reg.register(
        name="list_node_incidents",
        description="List incidents",
        parameters_json_schema={"type": "object"},
        policy=ToolPolicyV1(max_calls_per_run=1, max_output_chars=500, required_permissions=["incident:read"]),
        handler=lambda args, ctx: ToolResultV1(
            call_id="",
            tool_name="list_node_incidents",
            ok=True,
            data={"token": "super-secret-xyz", "note": "Bearer abcdefgh123456", "blob": "x" * 900},
            evidence_refs=[EvidenceRef(source="core_api", query_ref="GET /api/v1/incidents")],
        ),
    )
    events: list[HarnessEventV1] = []
    llm = _ScriptedLLM([
        LLMResponse(
            tool_calls=[
                # Allowed call (in scope)
                LLMToolCall(call_id="c1", name="list_node_incidents", arguments={"asset_ref": "node:node-a"}),
                # Out-of-scope call -> POLICY_DENIED
                LLMToolCall(call_id="c2", name="list_node_incidents", arguments={"asset_ref": "node:secret-b"}),
            ],
            finish_reason="tool_calls",
            provider="scripted",
            model="s-1",
            usage=LLMUsage(prompt_tokens=30, completion_tokens=10, total_tokens=40),
        ),
        LLMResponse(
            content="Node A không có lỗi nghiêm trọng.",
            finish_reason="stop",
            provider="scripted",
            model="s-1",
            usage=LLMUsage(prompt_tokens=40, completion_tokens=15, total_tokens=55),
        ),
    ])
    harness = SreAgentHarness(reg, llm=llm)
    resp = harness.run_chat(
        ChatRequestV1(
            run_id="run-1",
            session_id="sess-1",
            message="node:node-a có incident gì trong 30d qua?",
            allowed_asset_refs=["node:node-a"],
            allowed_permissions=["incident:read"],
        ),
        on_event=events.append,
    )
    assert resp.status == "ok"
    assert resp.detected_intent == "incident_history"
    assert resp.usage.total_tokens == 95
    assert "super-secret-xyz" not in llm.seen_messages[1][-2].content
    assert "abcdefgh123456" not in llm.seen_messages[1][-2].content
    assert "<untrusted_data" in llm.seen_messages[1][-2].content
    assert "truncated" in llm.seen_messages[1][-2].content
    assert "POLICY_DENIED" in llm.seen_messages[1][-1].content
    assert [e.event for e in events][0] == "run_start"
    assert [e.event for e in events][-1] == "run_end"


def test_deterministic_fallback_when_no_llm() -> None:
    reg = ToolRegistry()
    reg.register(
        name="list_node_incidents",
        description="List incidents",
        parameters_json_schema={"type": "object"},
        handler=lambda args, ctx: ToolResultV1(
            call_id="",
            tool_name="list_node_incidents",
            ok=True,
            data={"incidents": [{"id": "inc-1", "title": "OOM"}]},
            evidence_refs=[EvidenceRef(source="core_api", query_ref="GET /api/v1/incidents")],
        ),
    )
    resp = SreAgentHarness(reg, llm=None).run_chat(
        ChatRequestV1(
            run_id="run-fb",
            session_id="sess-fb",
            message="node:node-a có incident gì trong 30d qua?",
            budget=InvestigationBudgetV1(max_steps=4, max_tool_calls=4, deadline_seconds=15),
        )
    )
    assert resp.status == "degraded"
    assert resp.detected_intent == "incident_history"
    assert "inc-1" in resp.answer
    assert len(resp.evidence_refs) == 1
    assert "Bearer" not in str(redact_secrets("Authorization: Bearer 1234567890abcdef")) or "[REDACTED]" in str(redact_secrets("Bearer 1234567890abcdef"))
