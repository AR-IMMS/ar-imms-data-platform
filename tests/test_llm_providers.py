"""Unit tests for multi-provider ``LLMClientPort`` adapters (zero network calls)."""

from __future__ import annotations

import json
from typing import Any
from urllib.error import HTTPError

import pytest

from ai_runtime import llm as llm_mod
from ai_runtime.llm import (
    BRIEF_RESPONSE_JSON_SCHEMA,
    AnthropicLLMProvider,
    GeminiLLMProvider,
    NoopLLMProvider,
    OpenAICompatibleLLMProvider,
    create_llm_client_from_env,
)
from contracts.v1 import LLMMessage, LLMToolSpec


class _FakeResp:
    def __init__(self, payload: dict[str, Any]) -> None:
        self._bytes = json.dumps(payload).encode("utf-8")

    def read(self) -> bytes:
        return self._bytes

    def __enter__(self) -> _FakeResp:
        return self

    def __exit__(self, *args: object) -> bool:
        return False


def test_openai_compatible_json_schema_fallback_and_tool_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[dict[str, Any]] = []

    def _fake_urlopen(req: Any, timeout: float = 0) -> _FakeResp:
        _ = timeout
        body = json.loads(req.data.decode("utf-8"))
        calls.append({"url": req.full_url, "headers": dict(req.headers), "body": body})
        if body.get("response_format", {}).get("type") == "json_schema":
            raise HTTPError(req.full_url, 400, "json_schema unsupported", {}, None)  # type: ignore[arg-type]
        if "tools" in body:
            return _FakeResp({
                "model": "qwen2.5:14b",
                "choices": [{
                    "finish_reason": "tool_calls",
                    "message": {
                        "content": "",
                        "tool_calls": [{
                            "id": "tc-1",
                            "function": {"name": "search_knowledge", "arguments": '{"query": "oom"}'},
                        }],
                    },
                }],
                "usage": {"prompt_tokens": 20, "completion_tokens": 10, "total_tokens": 30},
            })
        return _FakeResp({
            "model": "qwen2.5:14b",
            "choices": [{
                "finish_reason": "stop",
                "message": {
                    "content": '{"summary":"ok","checklist":[],"worklog_draft":"w","evidence_query_refs":[]}'
                },
            }],
            "usage": {"prompt_tokens": 50, "completion_tokens": 15, "total_tokens": 65},
        })

    monkeypatch.setattr(llm_mod, "urlopen", _fake_urlopen)
    provider = OpenAICompatibleLLMProvider(
        base_url="http://localhost:11434/v1",
        model="qwen2.5:14b",
        api_key="local-secret",
    )

    resp = provider.generate_structured(
        [LLMMessage(role="user", content="hello")],
        json_schema=BRIEF_RESPONSE_JSON_SCHEMA,
        schema_name="incident_brief",
    )
    assert resp.parsed_json == {
        "summary": "ok",
        "checklist": [],
        "worklog_draft": "w",
        "evidence_query_refs": [],
    }
    assert resp.usage.total_tokens == 65
    assert calls[0]["url"] == "http://localhost:11434/v1/chat/completions"
    assert calls[0]["headers"]["Authorization"] == "Bearer local-secret"
    assert calls[1]["body"]["response_format"] == {"type": "json_object"}

    tool_resp = provider.generate_with_tools(
        [LLMMessage(role="user", content="find oom runbook")],
        tools=[LLMToolSpec(name="search_knowledge", description="RAG", parameters_json_schema={"type": "object"})],
    )
    assert tool_resp.finish_reason == "tool_calls"
    assert len(tool_resp.tool_calls) == 1
    assert tool_resp.tool_calls[0].name == "search_knowledge"
    assert tool_resp.tool_calls[0].arguments == {"query": "oom"}


def test_openai_compatible_repairs_invalid_json_once(monkeypatch: pytest.MonkeyPatch) -> None:
    attempt = 0

    def _fake_urlopen(req: Any, timeout: float = 0) -> _FakeResp:
        nonlocal attempt
        _ = (req, timeout)
        attempt += 1
        content = "not-json" if attempt == 1 else '{"summary":"fixed","checklist":[],"worklog_draft":"","evidence_query_refs":[]}'
        return _FakeResp({
            "model": "gpt-4o-mini",
            "choices": [{"finish_reason": "stop", "message": {"content": content}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5},
        })

    monkeypatch.setattr(llm_mod, "urlopen", _fake_urlopen)
    provider = OpenAICompatibleLLMProvider(base_url="http://gateway/v1", model="gpt-4o-mini")
    resp = provider.generate_structured(
        [LLMMessage(role="user", content="hi")],
        json_schema=BRIEF_RESPONSE_JSON_SCHEMA,
        schema_name="incident_brief",
    )
    assert attempt == 2
    assert resp.parsed_json is not None and resp.parsed_json["summary"] == "fixed"
    assert resp.usage.total_tokens == 30


def test_anthropic_provider_forced_tool_structured_and_tools(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[dict[str, Any]] = []

    def _fake_urlopen(req: Any, timeout: float = 0) -> _FakeResp:
        _ = timeout
        body = json.loads(req.data.decode("utf-8"))
        captured.append({"url": req.full_url, "headers": dict(req.headers), "body": body})
        return _FakeResp({
            "model": "claude-3-5-sonnet-latest",
            "stop_reason": "tool_use",
            "content": [{
                "type": "tool_use",
                "id": "toolu_1",
                "name": "incident_brief",
                "input": {"summary": "claude ok", "checklist": [], "worklog_draft": "", "evidence_query_refs": []},
            }],
            "usage": {"input_tokens": 40, "output_tokens": 12},
        })

    monkeypatch.setattr(llm_mod, "urlopen", _fake_urlopen)
    provider = AnthropicLLMProvider(api_key="sk-ant-test")
    resp = provider.generate_structured(
        [LLMMessage(role="system", content="sys"), LLMMessage(role="user", content="usr")],
        json_schema=BRIEF_RESPONSE_JSON_SCHEMA,
        schema_name="incident_brief",
    )
    assert resp.parsed_json is not None and resp.parsed_json["summary"] == "claude ok"
    assert resp.usage.total_tokens == 52
    assert captured[0]["headers"]["X-api-key"] == "sk-ant-test"
    assert captured[0]["body"]["tool_choice"] == {"type": "tool", "name": "incident_brief"}


def test_gemini_provider_uses_header_auth_never_query_string(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[dict[str, Any]] = []

    def _fake_urlopen(req: Any, timeout: float = 0) -> _FakeResp:
        _ = timeout
        captured.append({"url": req.full_url, "headers": dict(req.headers)})
        return _FakeResp({
            "candidates": [{
                "finishReason": "STOP",
                "content": {
                    "parts": [{
                        "text": '{"summary":"gem ok","checklist":[],"worklog_draft":"","evidence_query_refs":[]}'
                    }]
                },
            }],
            "usageMetadata": {"promptTokenCount": 33, "candidatesTokenCount": 11, "totalTokenCount": 44},
        })

    monkeypatch.setattr(llm_mod, "urlopen", _fake_urlopen)
    provider = GeminiLLMProvider(api_key="gem-secret-key", model="gemini-2.5-flash")
    resp = provider.generate_structured(
        [LLMMessage(role="system", content="sys"), LLMMessage(role="user", content="usr")],
        json_schema=BRIEF_RESPONSE_JSON_SCHEMA,
        schema_name="incident_brief",
    )
    assert resp.parsed_json is not None and resp.parsed_json["summary"] == "gem ok"
    assert resp.usage.total_tokens == 44
    assert "key=" not in captured[0]["url"]
    assert captured[0]["headers"]["X-goog-api-key"] == "gem-secret-key"


def test_noop_and_env_factory(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(RuntimeError, match="not configured"):
        NoopLLMProvider().generate_structured(
            [], json_schema=BRIEF_RESPONSE_JSON_SCHEMA, schema_name="incident_brief"
        )

    for key in ("LLM_PROVIDER", "LLM_API_KEY", "LLM_BASE_URL", "LLM_MODEL", "GEMINI_API_KEY", "ANTHROPIC_API_KEY"):
        monkeypatch.delenv(key, raising=False)
    assert create_llm_client_from_env() is None

    monkeypatch.setenv("LLM_PROVIDER", "openai_compatible")
    monkeypatch.setenv("LLM_BASE_URL", "http://127.0.0.1:8000/v1")
    monkeypatch.setenv("LLM_MODEL", "llama-3.1-8b")
    client = create_llm_client_from_env()
    assert isinstance(client, OpenAICompatibleLLMProvider)
    assert client.model_name == "llama-3.1-8b"

    monkeypatch.delenv("LLM_PROVIDER")
    monkeypatch.setenv("GEMINI_API_KEY", "gem-key")
    gem = create_llm_client_from_env()
    assert isinstance(gem, GeminiLLMProvider)


def test_gemini_provider_preserves_thought_signature_in_tool_turns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_bodies: list[dict[str, Any]] = []

    def _fake_urlopen(req: Any, timeout: float = 0) -> _FakeResp:
        _ = timeout
        captured_bodies.append(json.loads(req.data.decode("utf-8")))
        if len(captured_bodies) == 1:
            return _FakeResp({
                "candidates": [{
                    "finishReason": "STOP",
                    "content": {
                        "parts": [{
                            "functionCall": {
                                "id": "call_abc123",
                                "name": "search_knowledge",
                                "args": {"query": "OOMKilled"},
                            },
                            "thoughtSignature": "sig-xyz-987",
                        }]
                    },
                }],
                "usageMetadata": {"promptTokenCount": 20, "candidatesTokenCount": 10, "totalTokenCount": 30},
            })
        return _FakeResp({
            "candidates": [{
                "finishReason": "STOP",
                "content": {"parts": [{"text": "Grounded answer"}]},
            }],
            "usageMetadata": {"promptTokenCount": 40, "candidatesTokenCount": 12, "totalTokenCount": 52},
        })

    monkeypatch.setattr(llm_mod, "urlopen", _fake_urlopen)
    provider = GeminiLLMProvider(api_key="gem-secret-key", model="gemini-2.5-flash")
    msgs = [LLMMessage(role="user", content="OOMKilled steps?")]
    turn1 = provider.generate_with_tools(msgs, tools=[])
    assert len(turn1.tool_calls) == 1
    assert turn1.tool_calls[0].call_id == "call_abc123"
    assert turn1.tool_calls[0].thought_signature == "sig-xyz-987"

    msgs.append(LLMMessage(role="assistant", content="", tool_calls=turn1.tool_calls))
    msgs.append(
        LLMMessage(
            role="tool",
            name="search_knowledge",
            tool_call_id="call_abc123",
            content='{"hits":["rb-container-oom-killed"]}',
        )
    )
    turn2 = provider.generate_with_tools(msgs, tools=[])
    assert turn2.content == "Grounded answer"

    sent_fc_part = captured_bodies[1]["contents"][1]["parts"][0]
    assert sent_fc_part["thoughtSignature"] == "sig-xyz-987"
    assert sent_fc_part["functionCall"]["id"] == "call_abc123"
    assert sent_fc_part["functionCall"]["name"] == "search_knowledge"


def test_to_gemini_schema_handles_nested_additional_properties_and_nullable_types() -> None:
    from ai_runtime.llm import _to_gemini_schema
    from ai_runtime.scheduling.synthesizer import SCHEDULING_SYNTHESIS_JSON_SCHEMA

    converted = _to_gemini_schema(SCHEDULING_SYNTHESIS_JSON_SCHEMA)
    assert "additionalProperties" not in converted
    item_schema = converted["properties"]["checklist_draft"]["items"]
    assert "additionalProperties" not in item_schema
    assert item_schema["properties"]["runbook_ref"] == {"type": "string", "nullable": True}
    assert item_schema["required"] == ["title", "runbook_ref"]


def test_gemini_and_anthropic_coalesce_consecutive_tool_messages() -> None:
    msgs = [
        LLMMessage(role="user", content="check host"),
        LLMMessage(
            role="tool",
            name="list_node_incidents",
            tool_call_id="fc_1",
            content='{"incidents":[]}',
        ),
        LLMMessage(
            role="tool",
            name="get_asset_topology",
            tool_call_id="fc_2",
            content='{"asset_ref":"asset:1"}',
        ),
    ]

    _, gem_contents = GeminiLLMProvider._encode_messages(msgs)
    assert len(gem_contents) == 2
    assert gem_contents[1]["role"] == "user"
    assert len(gem_contents[1]["parts"]) == 2
    assert gem_contents[1]["parts"][0]["functionResponse"]["id"] == "fc_1"
    assert gem_contents[1]["parts"][1]["functionResponse"]["id"] == "fc_2"

    _, ant_contents = AnthropicLLMProvider._encode_messages(msgs)
    assert len(ant_contents) == 2
    assert ant_contents[1]["role"] == "user"
    assert len(ant_contents[1]["content"]) == 2
    assert ant_contents[1]["content"][0]["tool_use_id"] == "fc_1"
    assert ant_contents[1]["content"][1]["tool_use_id"] == "fc_2"


def test_gemini_parse_response_filters_thought_parts() -> None:
    provider = GeminiLLMProvider(api_key="gem-secret-key", model="gemini-2.5-flash")
    resp = provider._parse_response(
        {
            "candidates": [{
                "finishReason": "STOP",
                "content": {
                    "parts": [
                        {"thought": True, "text": "internal chain of thought"},
                        {"text": '{"rationale":"ok","checklist_draft":[]}'},
                    ]
                },
            }],
            "usageMetadata": {"promptTokenCount": 5, "candidatesTokenCount": 5},
        },
        latency_ms=10,
    )
    assert resp.content == '{"rationale":"ok","checklist_draft":[]}'
    assert "internal chain of thought" not in resp.content
