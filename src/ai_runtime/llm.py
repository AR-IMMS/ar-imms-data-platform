"""Multi-provider ``LLMClientPort`` adapters (OpenAI-compatible, Anthropic, Gemini, Noop).

All API keys are sent strictly via HTTP headers (never query strings) and are
never embedded in raised exceptions or logs.
"""

from __future__ import annotations

import json
import math
import os
import re
import time
from collections.abc import Iterator
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from contracts.v1 import (
    EvidenceBundleV1,
    InvestigationRequestV1,
    KnowledgeAnswerV1,
    LLMClientPort,
    LLMMessage,
    LLMProviderConfig,
    LLMResponse,
    LLMStreamChunk,
    LLMToolCall,
    LLMToolSpec,
    LLMUsage,
)

_CODE_FENCE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.IGNORECASE)

BRIEF_RESPONSE_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["summary", "checklist", "worklog_draft", "evidence_query_refs"],
    "properties": {
        "summary": {"type": "string"},
        "checklist": {"type": "array", "items": {"type": "string"}},
        "worklog_draft": {"type": "string"},
        "evidence_query_refs": {"type": "array", "items": {"type": "string"}},
    },
}


def _safe_nonneg_int(value: Any) -> int:
    if value is None or isinstance(value, bool):
        return 0
    try:
        num = float(value)
    except (TypeError, ValueError, OverflowError):
        return 0
    if not math.isfinite(num):
        return 0
    return max(0, int(num))


def _make_usage(prompt: Any, completion: Any, total: Any = None) -> LLMUsage:
    pt = _safe_nonneg_int(prompt)
    ct = _safe_nonneg_int(completion)
    tt = _safe_nonneg_int(total) if total is not None else pt + ct
    return LLMUsage(prompt_tokens=pt, completion_tokens=ct, total_tokens=max(tt, pt + ct))


def _parse_json_object(raw_text: str) -> dict[str, Any]:
    cleaned = _CODE_FENCE_RE.sub("", raw_text.strip()).strip()
    parsed = json.loads(cleaned)
    if not isinstance(parsed, dict):
        raise ValueError("LLM returned non-object JSON")
    return parsed


def _http_post_json(
    url: str,
    body: dict[str, Any],
    *,
    headers: dict[str, str],
    provider: str,
    timeout_s: float,
) -> dict[str, Any]:
    req = Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers={"Content-Type": "application/json", **headers},
        method="POST",
    )
    try:
        with urlopen(req, timeout=timeout_s) as resp:  # noqa: S310
            return json.loads(resp.read().decode("utf-8"))
    except HTTPError as exc:
        raise _ProviderHTTPError(provider, exc.code) from None
    except URLError as exc:
        raise RuntimeError(f"{provider} network error: {type(exc.reason).__name__}") from None


class _ProviderHTTPError(RuntimeError):
    def __init__(self, provider: str, status_code: int) -> None:
        super().__init__(f"{provider} API HTTP {status_code}")
        self.status_code = status_code


def _http_post_sse(
    url: str,
    body: dict[str, Any],
    *,
    headers: dict[str, str],
    provider: str,
    timeout_s: float,
) -> Iterator[tuple[str | None, str]]:
    """POST JSON and yield parsed ``(event_name, data)`` SSE frames incrementally."""
    req = Request(
        url,
        data=json.dumps(body).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Accept": "text/event-stream",
            **headers,
        },
        method="POST",
    )
    try:
        resp = urlopen(req, timeout=timeout_s)  # noqa: S310
    except HTTPError as exc:
        raise _ProviderHTTPError(provider, exc.code) from None
    except URLError as exc:
        raise RuntimeError(f"{provider} network error: {type(exc.reason).__name__}") from None

    with resp:
        event_name: str | None = None
        data_lines: list[str] = []
        for raw_line in resp:
            if isinstance(raw_line, bytes):
                line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
            else:
                line = str(raw_line).rstrip("\r\n")
            if line == "":
                if data_lines:
                    yield event_name, "\n".join(data_lines)
                    event_name = None
                    data_lines = []
                continue
            if line.startswith(":"):
                continue
            if line.startswith("event:"):
                event_name = line[6:].strip() or None
            elif line.startswith("data:"):
                data_lines.append(line[5:].lstrip(" "))
        if data_lines:
            yield event_name, "\n".join(data_lines)


def build_brief_messages(
    req: InvestigationRequestV1,
    evidence: EvidenceBundleV1,
    knowledge: KnowledgeAnswerV1,
) -> list[LLMMessage]:
    """Build strictly grounded chat messages for incident brief synthesis."""
    payload = {
        "incident_id": req.incident_id,
        "title": req.title,
        "snapshot_id": evidence.snapshot_id,
        "findings": [f.model_dump(by_alias=True) for f in evidence.findings[:12]],
        "rca_hypotheses": evidence.rca_hypotheses[:3],
        "missing_data": evidence.missing_data[:12],
        "rag_abstained": knowledge.abstained,
        "rag_citations": knowledge.citations[:5],
        "rag_checklist": knowledge.action_checklist[:6],
    }
    system = (
        "You are a read-only Data Center SRE assistant. "
        "Synthesize ONLY from the provided verified JSON evidence and cited runbooks. "
        "Never invent assets, metrics, PDU/power links, or ungrounded citations. "
        "For any metric listed in missing_data, explicitly state that telemetry is missing "
        "and never guess its value. "
        "Return strict JSON matching the requested schema: "
        '{"summary": str, "checklist": list[str], "worklog_draft": str, "evidence_query_refs": list[str]}.'
    )
    return [
        LLMMessage(role="system", content=system),
        LLMMessage(
            role="user",
            content=f"VERIFIED_EVIDENCE:\n{json.dumps(payload, ensure_ascii=False)}",
        ),
    ]


class NoopLLMProvider:
    """Signals that no LLM is configured so callers emit deterministic output."""

    provider_name = "noop"
    model_name = "none"

    def generate_structured(
        self,
        messages: list[LLMMessage],
        *,
        json_schema: dict[str, Any],
        schema_name: str,
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> LLMResponse:
        _ = (messages, json_schema, schema_name, temperature, max_tokens)
        raise RuntimeError("LLM provider not configured")

    def generate_with_tools(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[LLMToolSpec],
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> LLMResponse:
        _ = (messages, tools, temperature, max_tokens)
        raise RuntimeError("LLM provider not configured")

    def stream_with_tools(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[LLMToolSpec],
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> Iterator[LLMStreamChunk]:
        _ = (messages, tools, temperature, max_tokens)
        raise RuntimeError("LLM provider not configured")
        yield  # pragma: no cover


class OpenAICompatibleLLMProvider:
    """Adapter for OpenAI Chat Completions, vLLM, Ollama, LiteLLM, or internal gateways."""

    provider_name = "openai_compatible"

    def __init__(
        self,
        *,
        base_url: str,
        model: str,
        api_key: str | None = None,
        temperature: float = 0.1,
        timeout_s: float = 30.0,
        max_tokens: int = 2048,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        if not base_url or not base_url.strip():
            raise ValueError("base_url is required for OpenAICompatibleLLMProvider")
        self.base_url = base_url.rstrip("/")
        self.model_name = model
        self._api_key = (api_key or "").strip() or None
        self.temperature = temperature
        self.timeout_s = timeout_s
        self.max_tokens = max_tokens
        self.extra_headers = dict(extra_headers or {})

    def _headers(self) -> dict[str, str]:
        headers = dict(self.extra_headers)
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"
        return headers

    def _endpoint(self) -> str:
        return (
            self.base_url
            if self.base_url.endswith("/chat/completions")
            else f"{self.base_url}/chat/completions"
        )

    @staticmethod
    def _encode_messages(messages: list[LLMMessage]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for msg in messages:
            entry: dict[str, Any] = {"role": msg.role, "content": msg.content}
            if msg.role == "tool" and msg.tool_call_id:
                entry["tool_call_id"] = msg.tool_call_id
            if msg.name:
                entry["name"] = msg.name
            if msg.tool_calls:
                entry["tool_calls"] = [
                    {
                        "id": tc.call_id,
                        "type": "function",
                        "function": {
                            "name": tc.name,
                            "arguments": json.dumps(tc.arguments, ensure_ascii=False),
                        },
                    }
                    for tc in msg.tool_calls
                ]
            out.append(entry)
        return out

    def _parse_response(self, data: dict[str, Any], latency_ms: int) -> LLMResponse:
        choices = data.get("choices") or []
        if not choices:
            raise RuntimeError("openai_compatible returned zero choices")
        msg = choices[0].get("message") or {}
        raw_content = msg.get("content") or ""
        if isinstance(raw_content, list):
            raw_content = "".join(str(p.get("text", "")) for p in raw_content if isinstance(p, dict))
        tool_calls: list[LLMToolCall] = []
        for raw_tc in msg.get("tool_calls") or []:
            fn = raw_tc.get("function") or {}
            raw_args = fn.get("arguments") or "{}"
            try:
                args = json.loads(raw_args) if isinstance(raw_args, str) else dict(raw_args)
            except (json.JSONDecodeError, TypeError, ValueError):
                args = {}
            tool_calls.append(
                LLMToolCall(
                    call_id=str(raw_tc.get("id") or f"call-{len(tool_calls) + 1}"),
                    name=str(fn.get("name") or ""),
                    arguments=args if isinstance(args, dict) else {},
                )
            )
        usage_raw = data.get("usage") or {}
        finish_raw = str(choices[0].get("finish_reason") or "stop")
        finish: Any = (
            "tool_calls"
            if tool_calls or finish_raw == "tool_calls"
            else ("length" if finish_raw == "length" else "stop")
        )
        return LLMResponse(
            content=str(raw_content),
            tool_calls=tool_calls,
            finish_reason=finish,
            model=str(data.get("model") or self.model_name),
            provider=self.provider_name,
            usage=_make_usage(
                usage_raw.get("prompt_tokens"),
                usage_raw.get("completion_tokens"),
                usage_raw.get("total_tokens"),
            ),
            latency_ms=latency_ms,
        )

    def generate_structured(
        self,
        messages: list[LLMMessage],
        *,
        json_schema: dict[str, Any],
        schema_name: str,
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> LLMResponse:
        temp = self.temperature if temperature is None else temperature
        toks = self.max_tokens if max_tokens is None else max_tokens
        encoded = self._encode_messages(messages)
        t0 = time.monotonic()

        body: dict[str, Any] = {
            "model": self.model_name,
            "messages": encoded,
            "temperature": temp,
            "max_tokens": toks,
            "response_format": {
                "type": "json_schema",
                "json_schema": {"name": schema_name, "strict": True, "schema": json_schema},
            },
        }
        try:
            data = _http_post_json(
                self._endpoint(),
                body,
                headers=self._headers(),
                provider=self.provider_name,
                timeout_s=self.timeout_s,
            )
        except _ProviderHTTPError as exc:
            if exc.status_code not in {400, 422}:
                raise
            # Fallback for servers (e.g., older Ollama / gateways) lacking json_schema support.
            body["response_format"] = {"type": "json_object"}
            data = _http_post_json(
                self._endpoint(),
                body,
                headers=self._headers(),
                provider=self.provider_name,
                timeout_s=self.timeout_s,
            )

        resp = self._parse_response(data, int((time.monotonic() - t0) * 1000))
        try:
            resp.parsed_json = _parse_json_object(resp.content)
            return resp
        except ValueError:
            # One lightweight self-repair turn when a local model emits slightly malformed JSON.
            repair_messages = [
                *encoded,
                {"role": "assistant", "content": resp.content},
                {
                    "role": "user",
                    "content": (
                        "Your previous reply was not a valid JSON object. "
                        f"Return ONLY valid JSON matching schema '{schema_name}'."
                    ),
                },
            ]
            body["messages"] = repair_messages
            body["response_format"] = {"type": "json_object"}
            repaired_data = _http_post_json(
                self._endpoint(),
                body,
                headers=self._headers(),
                provider=self.provider_name,
                timeout_s=self.timeout_s,
            )
            repaired = self._parse_response(repaired_data, int((time.monotonic() - t0) * 1000))
            repaired.parsed_json = _parse_json_object(repaired.content)
            repaired.usage = _make_usage(
                resp.usage.prompt_tokens + repaired.usage.prompt_tokens,
                resp.usage.completion_tokens + repaired.usage.completion_tokens,
            )
            return repaired

    def generate_with_tools(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[LLMToolSpec],
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> LLMResponse:
        body: dict[str, Any] = {
            "model": self.model_name,
            "messages": self._encode_messages(messages),
            "temperature": self.temperature if temperature is None else temperature,
            "max_tokens": self.max_tokens if max_tokens is None else max_tokens,
        }
        if tools:
            body["tools"] = [
                {
                    "type": "function",
                    "function": {
                        "name": t.name,
                        "description": t.description,
                        "parameters": t.parameters_json_schema,
                    },
                }
                for t in tools
            ]
            body["tool_choice"] = "auto"
        t0 = time.monotonic()
        data = _http_post_json(
            self._endpoint(),
            body,
            headers=self._headers(),
            provider=self.provider_name,
            timeout_s=self.timeout_s,
        )
        return self._parse_response(data, int((time.monotonic() - t0) * 1000))

    def stream_with_tools(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[LLMToolSpec],
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> Iterator[LLMStreamChunk]:
        body: dict[str, Any] = {
            "model": self.model_name,
            "messages": self._encode_messages(messages),
            "temperature": self.temperature if temperature is None else temperature,
            "max_tokens": self.max_tokens if max_tokens is None else max_tokens,
            "stream": True,
            "stream_options": {"include_usage": True},
        }
        if tools:
            body["tools"] = [
                {
                    "type": "function",
                    "function": {
                        "name": t.name,
                        "description": t.description,
                        "parameters": t.parameters_json_schema,
                    },
                }
                for t in tools
            ]
            body["tool_choice"] = "auto"
        t0 = time.monotonic()
        try:
            events = _http_post_sse(
                self._endpoint(),
                body,
                headers=self._headers(),
                provider=self.provider_name,
                timeout_s=self.timeout_s,
            )
            first_iter = iter(events)
            first_event = next(first_iter, None)
        except _ProviderHTTPError as exc:
            if exc.status_code not in {400, 422} or "stream_options" not in body:
                raise
            body.pop("stream_options", None)
            first_iter = iter(
                _http_post_sse(
                    self._endpoint(),
                    body,
                    headers=self._headers(),
                    provider=self.provider_name,
                    timeout_s=self.timeout_s,
                )
            )
            first_event = next(first_iter, None)

        text_parts: list[str] = []
        thinking_parts: list[str] = []
        tc_acc: dict[int, dict[str, str]] = {}
        usage = LLMUsage()
        model = self.model_name
        finish_raw = "stop"

        def _iter_all() -> Iterator[tuple[str | None, str]]:
            if first_event is not None:
                yield first_event
            yield from first_iter

        for _, raw_data in _iter_all():
            stripped = raw_data.strip()
            if not stripped or stripped == "[DONE]":
                continue
            try:
                chunk = json.loads(stripped)
            except json.JSONDecodeError:
                continue
            if not isinstance(chunk, dict):
                continue
            if chunk.get("model"):
                model = str(chunk["model"])
            usage_raw = chunk.get("usage")
            if isinstance(usage_raw, dict):
                usage = _make_usage(
                    usage_raw.get("prompt_tokens"),
                    usage_raw.get("completion_tokens"),
                    usage_raw.get("total_tokens"),
                )
            choices = chunk.get("choices") or []
            if not choices:
                continue
            choice0 = choices[0]
            if choice0.get("finish_reason"):
                finish_raw = str(choice0["finish_reason"])
            delta = choice0.get("delta") or {}
            reasoning = delta.get("reasoning_content") or delta.get("reasoning")
            if isinstance(reasoning, str) and reasoning:
                thinking_parts.append(reasoning)
                yield LLMStreamChunk(kind="thinking_delta", delta=reasoning)
            content = delta.get("content")
            if isinstance(content, str) and content:
                text_parts.append(content)
                yield LLMStreamChunk(kind="text_delta", delta=content)
            for item in delta.get("tool_calls") or []:
                if not isinstance(item, dict):
                    continue
                idx = int(item.get("index", 0))
                slot = tc_acc.setdefault(idx, {"id": "", "name": "", "args": ""})
                if item.get("id"):
                    slot["id"] = str(item["id"])
                fn = item.get("function") or {}
                if isinstance(fn, dict):
                    if fn.get("name"):
                        slot["name"] += str(fn["name"])
                    if fn.get("arguments"):
                        slot["args"] += str(fn["arguments"])

        tool_calls: list[LLMToolCall] = []
        for idx in sorted(tc_acc):
            slot = tc_acc[idx]
            try:
                parsed_args = json.loads(slot["args"]) if slot["args"] else {}
            except (json.JSONDecodeError, TypeError, ValueError):
                parsed_args = {}
            tc = LLMToolCall(
                call_id=slot["id"] or f"call-{idx + 1}",
                name=slot["name"],
                arguments=parsed_args if isinstance(parsed_args, dict) else {},
            )
            tool_calls.append(tc)
            yield LLMStreamChunk(kind="tool_call", tool_call=tc)

        finish: Any = (
            "tool_calls"
            if tool_calls or finish_raw == "tool_calls"
            else ("length" if finish_raw == "length" else "stop")
        )
        yield LLMStreamChunk(
            kind="done",
            response=LLMResponse(
                content="".join(text_parts),
                thinking="".join(thinking_parts),
                tool_calls=tool_calls,
                finish_reason=finish,
                model=model,
                provider=self.provider_name,
                usage=usage,
                latency_ms=int((time.monotonic() - t0) * 1000),
            ),
        )


def _to_gemini_schema(schema: Any) -> Any:
    """Recursively translate JSON Schema to Gemini's OpenAPI 3.0 subset."""
    if isinstance(schema, list):
        return [_to_gemini_schema(item) for item in schema]
    if not isinstance(schema, dict):
        return schema
    out: dict[str, Any] = {}
    nullable = bool(schema.get("nullable", False))
    for key, value in schema.items():
        if key in {"additionalProperties", "$schema"}:
            continue
        if key == "type" and isinstance(value, list):
            non_null = [t for t in value if t != "null"]
            if "null" in value:
                nullable = True
            if len(non_null) == 1:
                out["type"] = non_null[0]
            elif non_null:
                out["anyOf"] = [{"type": t} for t in non_null]
            continue
        if key in {"properties", "items", "anyOf", "oneOf", "allOf"}:
            if key == "properties" and isinstance(value, dict):
                out[key] = {pk: _to_gemini_schema(pv) for pk, pv in value.items()}
            else:
                out[key] = _to_gemini_schema(value)
            continue
        out[key] = value
    if nullable:
        out["nullable"] = True
    return out


class AnthropicLLMProvider:
    """Adapter for Anthropic Messages API (Claude) with forced tool-use structured output."""

    provider_name = "anthropic"

    def __init__(
        self,
        *,
        api_key: str,
        model: str = "claude-3-5-sonnet-latest",
        base_url: str = "https://api.anthropic.com",
        temperature: float = 0.1,
        timeout_s: float = 30.0,
        max_tokens: int = 2048,
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        if not api_key or not api_key.strip():
            raise ValueError("api_key is required for AnthropicLLMProvider")
        self._api_key = api_key.strip()
        self.model_name = model
        self.base_url = base_url.rstrip("/")
        self.temperature = temperature
        self.timeout_s = timeout_s
        self.max_tokens = max_tokens
        self.extra_headers = dict(extra_headers or {})

    def _headers(self) -> dict[str, str]:
        return {
            "x-api-key": self._api_key,
            "anthropic-version": "2023-06-01",
            **self.extra_headers,
        }

    @staticmethod
    def _encode_messages(messages: list[LLMMessage]) -> tuple[str | None, list[dict[str, Any]]]:
        system_parts: list[str] = []
        encoded: list[dict[str, Any]] = []
        for msg in messages:
            if msg.role == "system":
                if msg.content:
                    system_parts.append(msg.content)
                continue
            if msg.role == "tool":
                block = {
                    "type": "tool_result",
                    "tool_use_id": msg.tool_call_id or "call-1",
                    "content": msg.content,
                }
                if (
                    encoded
                    and encoded[-1]["role"] == "user"
                    and isinstance(encoded[-1]["content"], list)
                    and encoded[-1]["content"]
                    and encoded[-1]["content"][0].get("type") == "tool_result"
                ):
                    encoded[-1]["content"].append(block)
                else:
                    encoded.append({"role": "user", "content": [block]})
                continue
            if msg.role == "assistant" and msg.tool_calls:
                blocks: list[dict[str, Any]] = []
                if msg.content:
                    blocks.append({"type": "text", "text": msg.content})
                for tc in msg.tool_calls:
                    blocks.append({
                        "type": "tool_use",
                        "id": tc.call_id,
                        "name": tc.name,
                        "input": tc.arguments,
                    })
                encoded.append({"role": "assistant", "content": blocks})
                continue
            encoded.append({"role": msg.role, "content": msg.content})
        return ("\n\n".join(system_parts) if system_parts else None), encoded

    def _parse_response(self, data: dict[str, Any], latency_ms: int) -> LLMResponse:
        content_parts: list[str] = []
        tool_calls: list[LLMToolCall] = []
        for block in data.get("content") or []:
            if block.get("type") == "text":
                content_parts.append(str(block.get("text") or ""))
            elif block.get("type") == "tool_use":
                args = block.get("input")
                tool_calls.append(
                    LLMToolCall(
                        call_id=str(block.get("id") or f"call-{len(tool_calls) + 1}"),
                        name=str(block.get("name") or ""),
                        arguments=args if isinstance(args, dict) else {},
                    )
                )
        usage_raw = data.get("usage") or {}
        stop_reason = str(data.get("stop_reason") or "end_turn")
        finish: Any = (
            "tool_calls"
            if tool_calls or stop_reason == "tool_use"
            else ("length" if stop_reason == "max_tokens" else "stop")
        )
        return LLMResponse(
            content="".join(content_parts),
            tool_calls=tool_calls,
            finish_reason=finish,
            model=str(data.get("model") or self.model_name),
            provider=self.provider_name,
            usage=_make_usage(usage_raw.get("input_tokens"), usage_raw.get("output_tokens")),
            latency_ms=latency_ms,
        )

    def generate_structured(
        self,
        messages: list[LLMMessage],
        *,
        json_schema: dict[str, Any],
        schema_name: str,
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> LLMResponse:
        system_text, encoded = self._encode_messages(messages)
        body: dict[str, Any] = {
            "model": self.model_name,
            "messages": encoded,
            "max_tokens": self.max_tokens if max_tokens is None else max_tokens,
            "temperature": self.temperature if temperature is None else temperature,
            "tools": [
                {
                    "name": schema_name,
                    "description": f"Emit structured JSON payload for {schema_name}.",
                    "input_schema": json_schema,
                }
            ],
            "tool_choice": {"type": "tool", "name": schema_name},
        }
        if system_text:
            body["system"] = system_text
        t0 = time.monotonic()
        data = _http_post_json(
            f"{self.base_url}/v1/messages",
            body,
            headers=self._headers(),
            provider=self.provider_name,
            timeout_s=self.timeout_s,
        )
        resp = self._parse_response(data, int((time.monotonic() - t0) * 1000))
        matched = next((tc for tc in resp.tool_calls if tc.name == schema_name), None)
        if matched is not None:
            resp.parsed_json = matched.arguments
            resp.finish_reason = "stop"
        else:
            resp.parsed_json = _parse_json_object(resp.content)
        return resp

    def generate_with_tools(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[LLMToolSpec],
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> LLMResponse:
        system_text, encoded = self._encode_messages(messages)
        body: dict[str, Any] = {
            "model": self.model_name,
            "messages": encoded,
            "max_tokens": self.max_tokens if max_tokens is None else max_tokens,
            "temperature": self.temperature if temperature is None else temperature,
        }
        if system_text:
            body["system"] = system_text
        if tools:
            body["tools"] = [
                {
                    "name": t.name,
                    "description": t.description,
                    "input_schema": t.parameters_json_schema,
                }
                for t in tools
            ]
        t0 = time.monotonic()
        data = _http_post_json(
            f"{self.base_url}/v1/messages",
            body,
            headers=self._headers(),
            provider=self.provider_name,
            timeout_s=self.timeout_s,
        )
        return self._parse_response(data, int((time.monotonic() - t0) * 1000))

    def stream_with_tools(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[LLMToolSpec],
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> Iterator[LLMStreamChunk]:
        system_text, encoded = self._encode_messages(messages)
        body: dict[str, Any] = {
            "model": self.model_name,
            "messages": encoded,
            "max_tokens": self.max_tokens if max_tokens is None else max_tokens,
            "temperature": self.temperature if temperature is None else temperature,
            "stream": True,
        }
        if system_text:
            body["system"] = system_text
        if tools:
            body["tools"] = [
                {
                    "name": t.name,
                    "description": t.description,
                    "input_schema": t.parameters_json_schema,
                }
                for t in tools
            ]
        t0 = time.monotonic()
        text_parts: list[str] = []
        thinking_parts: list[str] = []
        tool_calls: list[LLMToolCall] = []
        active_blocks: dict[int, dict[str, Any]] = {}
        input_tokens = 0
        output_tokens = 0
        stop_reason = "end_turn"
        model = self.model_name

        for event_name, raw_data in _http_post_sse(
            f"{self.base_url}/v1/messages",
            body,
            headers=self._headers(),
            provider=self.provider_name,
            timeout_s=self.timeout_s,
        ):
            try:
                data = json.loads(raw_data)
            except json.JSONDecodeError:
                continue
            if not isinstance(data, dict):
                continue
            ev = event_name or str(data.get("type") or "")
            if ev == "message_start":
                msg = data.get("message") or {}
                if msg.get("model"):
                    model = str(msg["model"])
                usage_raw = msg.get("usage") or {}
                input_tokens = _safe_nonneg_int(usage_raw.get("input_tokens"))
            elif ev == "content_block_start":
                idx = int(data.get("index", 0))
                blk = data.get("content_block") or {}
                active_blocks[idx] = {
                    "type": blk.get("type"),
                    "id": blk.get("id") or f"call-{len(tool_calls) + 1}",
                    "name": blk.get("name") or "",
                    "json_buf": "",
                    "input": blk.get("input") if isinstance(blk.get("input"), dict) else None,
                }
            elif ev == "content_block_delta":
                delta = data.get("delta") or {}
                dtype = delta.get("type")
                if dtype == "text_delta" and delta.get("text"):
                    piece = str(delta["text"])
                    text_parts.append(piece)
                    yield LLMStreamChunk(kind="text_delta", delta=piece)
                elif dtype == "thinking_delta" and delta.get("thinking"):
                    piece = str(delta["thinking"])
                    thinking_parts.append(piece)
                    yield LLMStreamChunk(kind="thinking_delta", delta=piece)
                elif dtype == "input_json_delta" and delta.get("partial_json") is not None:
                    idx = int(data.get("index", 0))
                    if idx in active_blocks:
                        active_blocks[idx]["json_buf"] += str(delta["partial_json"])
            elif ev == "content_block_stop":
                idx = int(data.get("index", 0))
                blk = active_blocks.pop(idx, None)
                if blk and blk.get("type") == "tool_use":
                    raw_buf = str(blk.get("json_buf") or "").strip()
                    if raw_buf:
                        try:
                            args = json.loads(raw_buf)
                        except (json.JSONDecodeError, TypeError, ValueError):
                            args = {}
                    else:
                        args = blk.get("input") or {}
                    tc = LLMToolCall(
                        call_id=str(blk["id"]),
                        name=str(blk["name"]),
                        arguments=args if isinstance(args, dict) else {},
                    )
                    tool_calls.append(tc)
                    yield LLMStreamChunk(kind="tool_call", tool_call=tc)
            elif ev == "message_delta":
                delta = data.get("delta") or {}
                if delta.get("stop_reason"):
                    stop_reason = str(delta["stop_reason"])
                usage_raw = data.get("usage") or {}
                if "output_tokens" in usage_raw:
                    output_tokens = _safe_nonneg_int(usage_raw.get("output_tokens"))

        finish: Any = (
            "tool_calls"
            if tool_calls or stop_reason == "tool_use"
            else ("length" if stop_reason == "max_tokens" else "stop")
        )
        yield LLMStreamChunk(
            kind="done",
            response=LLMResponse(
                content="".join(text_parts),
                thinking="".join(thinking_parts),
                tool_calls=tool_calls,
                finish_reason=finish,
                model=model,
                provider=self.provider_name,
                usage=_make_usage(input_tokens, output_tokens),
                latency_ms=int((time.monotonic() - t0) * 1000),
            ),
        )


class GeminiLLMProvider:
    """Adapter for Gemini ``generateContent`` using header-based ``x-goog-api-key`` auth."""

    provider_name = "gemini"

    def __init__(
        self,
        api_key: str,
        *,
        model: str = "gemini-2.5-flash",
        base_url: str = "https://generativelanguage.googleapis.com",
        temperature: float = 0.1,
        timeout_s: float = 25.0,
        max_tokens: int = 2048,
        extra_headers: dict[str, str] | None = None,
        include_thoughts: bool | None = None,
    ) -> None:
        if not api_key or not api_key.strip():
            raise ValueError("Gemini API key is required")
        self._api_key = api_key.strip()
        self.model_name = model
        self.base_url = base_url.rstrip("/")
        self.temperature = temperature
        self.timeout_s = timeout_s
        self.max_tokens = max_tokens
        self.extra_headers = dict(extra_headers or {})
        self.include_thoughts = (
            self.model_name.startswith("gemini-2.5")
            if include_thoughts is None
            else include_thoughts
        )

    def _headers(self) -> dict[str, str]:
        return {"x-goog-api-key": self._api_key, **self.extra_headers}

    def _endpoint(self) -> str:
        return f"{self.base_url}/v1beta/models/{self.model_name}:generateContent"

    def _stream_endpoint(self) -> str:
        return f"{self.base_url}/v1beta/models/{self.model_name}:streamGenerateContent?alt=sse"

    @staticmethod
    def _encode_messages(messages: list[LLMMessage]) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
        system_parts: list[str] = []
        contents: list[dict[str, Any]] = []
        for msg in messages:
            if msg.role == "system":
                if msg.content:
                    system_parts.append(msg.content)
                continue
            if msg.role == "tool":
                try:
                    payload = json.loads(msg.content)
                except (json.JSONDecodeError, TypeError, ValueError):
                    payload = {"result": msg.content}
                fr_obj: dict[str, Any] = {
                    "name": msg.name or "tool",
                    "response": payload if isinstance(payload, dict) else {"result": payload},
                }
                if msg.tool_call_id and not msg.tool_call_id.startswith("gemini-call-"):
                    fr_obj["id"] = msg.tool_call_id
                fr_part = {"functionResponse": fr_obj}
                if (
                    contents
                    and contents[-1]["role"] == "user"
                    and contents[-1]["parts"]
                    and "functionResponse" in contents[-1]["parts"][0]
                ):
                    contents[-1]["parts"].append(fr_part)
                else:
                    contents.append({"role": "user", "parts": [fr_part]})
                continue
            role = "model" if msg.role == "assistant" else "user"
            parts: list[dict[str, Any]] = []
            if msg.content:
                parts.append({"text": msg.content})
            for tc in msg.tool_calls:
                fc_obj: dict[str, Any] = {"name": tc.name, "args": tc.arguments}
                if tc.call_id and not tc.call_id.startswith("gemini-call-"):
                    fc_obj["id"] = tc.call_id
                fc_part: dict[str, Any] = {"functionCall": fc_obj}
                if tc.thought_signature:
                    fc_part["thoughtSignature"] = tc.thought_signature
                parts.append(fc_part)
            if parts:
                contents.append({"role": role, "parts": parts})
        system_instr = (
            {"parts": [{"text": "\n\n".join(system_parts)}]} if system_parts else None
        )
        return system_instr, contents

    def _parse_response(self, data: dict[str, Any], latency_ms: int) -> LLMResponse:
        candidates = data.get("candidates") or []
        if not candidates:
            raise RuntimeError("gemini API returned zero candidates")
        parts = (candidates[0].get("content") or {}).get("parts") or []
        text_chunks: list[str] = []
        tool_calls: list[LLMToolCall] = []
        for part in parts:
            if part.get("thought") is True:
                continue
            if "text" in part and part["text"] is not None:
                text_chunks.append(str(part["text"]))
            if isinstance(part.get("functionCall"), dict):
                fc = part["functionCall"]
                args = fc.get("args")
                raw_sig = part.get("thoughtSignature")
                tool_calls.append(
                    LLMToolCall(
                        call_id=str(fc.get("id") or f"gemini-call-{len(tool_calls) + 1}"),
                        name=str(fc.get("name") or ""),
                        arguments=args if isinstance(args, dict) else {},
                        thought_signature=str(raw_sig) if raw_sig else None,
                    )
                )
        usage_raw = data.get("usageMetadata") or {}
        finish_raw = str(candidates[0].get("finishReason") or "STOP")
        finish: Any = (
            "tool_calls"
            if tool_calls
            else ("length" if finish_raw == "MAX_TOKENS" else "stop")
        )
        return LLMResponse(
            content="".join(text_chunks),
            tool_calls=tool_calls,
            finish_reason=finish,
            model=self.model_name,
            provider=self.provider_name,
            usage=_make_usage(
                usage_raw.get("promptTokenCount"),
                usage_raw.get("candidatesTokenCount"),
                usage_raw.get("totalTokenCount"),
            ),
            latency_ms=latency_ms,
        )

    def generate_structured(
        self,
        messages: list[LLMMessage],
        *,
        json_schema: dict[str, Any],
        schema_name: str,
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> LLMResponse:
        _ = schema_name
        system_instr, contents = self._encode_messages(messages)
        body: dict[str, Any] = {
            "contents": contents,
            "generationConfig": {
                "temperature": self.temperature if temperature is None else temperature,
                "maxOutputTokens": self.max_tokens if max_tokens is None else max_tokens,
                "responseMimeType": "application/json",
            },
        }
        if system_instr:
            body["systemInstruction"] = system_instr
        # Recursively normalize JSON Schema to Gemini's OpenAPI 3.0 subset.
        body["generationConfig"]["responseSchema"] = _to_gemini_schema(json_schema)
        t0 = time.monotonic()
        data = _http_post_json(
            self._endpoint(),
            body,
            headers=self._headers(),
            provider=self.provider_name,
            timeout_s=self.timeout_s,
        )
        resp = self._parse_response(data, int((time.monotonic() - t0) * 1000))
        resp.parsed_json = _parse_json_object(resp.content)
        return resp

    def generate_with_tools(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[LLMToolSpec],
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> LLMResponse:
        system_instr, contents = self._encode_messages(messages)
        body: dict[str, Any] = {
            "contents": contents,
            "generationConfig": {
                "temperature": self.temperature if temperature is None else temperature,
                "maxOutputTokens": self.max_tokens if max_tokens is None else max_tokens,
            },
        }
        if system_instr:
            body["systemInstruction"] = system_instr
        if tools:
            body["tools"] = [
                {
                    "functionDeclarations": [
                        {
                            "name": t.name,
                            "description": t.description,
                            "parameters": t.parameters_json_schema,
                        }
                        for t in tools
                    ]
                }
            ]
        t0 = time.monotonic()
        data = _http_post_json(
            self._endpoint(),
            body,
            headers=self._headers(),
            provider=self.provider_name,
            timeout_s=self.timeout_s,
        )
        return self._parse_response(data, int((time.monotonic() - t0) * 1000))

    def stream_with_tools(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[LLMToolSpec],
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> Iterator[LLMStreamChunk]:
        system_instr, contents = self._encode_messages(messages)
        gen_cfg: dict[str, Any] = {
            "temperature": self.temperature if temperature is None else temperature,
            "maxOutputTokens": self.max_tokens if max_tokens is None else max_tokens,
        }
        if self.include_thoughts:
            gen_cfg["thinkingConfig"] = {"includeThoughts": True}
        body: dict[str, Any] = {
            "contents": contents,
            "generationConfig": gen_cfg,
        }
        if system_instr:
            body["systemInstruction"] = system_instr
        if tools:
            body["tools"] = [
                {
                    "functionDeclarations": [
                        {
                            "name": t.name,
                            "description": t.description,
                            "parameters": t.parameters_json_schema,
                        }
                        for t in tools
                    ]
                }
            ]
        t0 = time.monotonic()
        try:
            first_iter = iter(
                _http_post_sse(
                    self._stream_endpoint(),
                    body,
                    headers=self._headers(),
                    provider=self.provider_name,
                    timeout_s=self.timeout_s,
                )
            )
            first_event = next(first_iter, None)
        except _ProviderHTTPError as exc:
            if exc.status_code != 400 or "thinkingConfig" not in body["generationConfig"]:
                raise
            body["generationConfig"].pop("thinkingConfig", None)
            first_iter = iter(
                _http_post_sse(
                    self._stream_endpoint(),
                    body,
                    headers=self._headers(),
                    provider=self.provider_name,
                    timeout_s=self.timeout_s,
                )
            )
            first_event = next(first_iter, None)

        text_parts: list[str] = []
        thinking_parts: list[str] = []
        tool_calls: list[LLMToolCall] = []
        usage = LLMUsage()
        finish_raw = "STOP"

        def _iter_all() -> Iterator[tuple[str | None, str]]:
            if first_event is not None:
                yield first_event
            yield from first_iter

        for _, raw_data in _iter_all():
            stripped = raw_data.strip()
            if not stripped:
                continue
            try:
                data = json.loads(stripped)
            except json.JSONDecodeError:
                continue
            if not isinstance(data, dict):
                continue
            usage_raw = data.get("usageMetadata")
            if isinstance(usage_raw, dict):
                usage = _make_usage(
                    usage_raw.get("promptTokenCount"),
                    usage_raw.get("candidatesTokenCount"),
                    usage_raw.get("totalTokenCount"),
                )
            candidates = data.get("candidates") or []
            if not candidates:
                continue
            cand0 = candidates[0]
            if cand0.get("finishReason"):
                finish_raw = str(cand0["finishReason"])
            parts = (cand0.get("content") or {}).get("parts") or []
            for part in parts:
                if part.get("thought") is True:
                    t = part.get("text")
                    if t is not None and str(t):
                        piece = str(t)
                        thinking_parts.append(piece)
                        yield LLMStreamChunk(kind="thinking_delta", delta=piece)
                    continue
                if "text" in part and part["text"] is not None and str(part["text"]):
                    piece = str(part["text"])
                    text_parts.append(piece)
                    yield LLMStreamChunk(kind="text_delta", delta=piece)
                if isinstance(part.get("functionCall"), dict):
                    fc = part["functionCall"]
                    args = fc.get("args")
                    raw_sig = part.get("thoughtSignature")
                    tc = LLMToolCall(
                        call_id=str(fc.get("id") or f"gemini-call-{len(tool_calls) + 1}"),
                        name=str(fc.get("name") or ""),
                        arguments=args if isinstance(args, dict) else {},
                        thought_signature=str(raw_sig) if raw_sig else None,
                    )
                    tool_calls.append(tc)
                    yield LLMStreamChunk(kind="tool_call", tool_call=tc)

        finish: Any = (
            "tool_calls"
            if tool_calls
            else ("length" if finish_raw == "MAX_TOKENS" else "stop")
        )
        yield LLMStreamChunk(
            kind="done",
            response=LLMResponse(
                content="".join(text_parts),
                thinking="".join(thinking_parts),
                tool_calls=tool_calls,
                finish_reason=finish,
                model=self.model_name,
                provider=self.provider_name,
                usage=usage,
                latency_ms=int((time.monotonic() - t0) * 1000),
            ),
        )


def create_llm_client(config: LLMProviderConfig) -> LLMClientPort:
    """Instantiate a concrete ``LLMClientPort`` from ``LLMProviderConfig``."""
    if config.provider == "noop":
        return NoopLLMProvider()
    if config.provider == "openai_compatible":
        base_url = config.base_url or "https://api.openai.com/v1"
        return OpenAICompatibleLLMProvider(
            base_url=base_url,
            model=config.model,
            api_key=config.api_key,
            temperature=config.temperature,
            timeout_s=config.timeout_s,
            max_tokens=config.max_tokens,
            extra_headers=config.extra_headers,
        )
    if config.provider == "anthropic":
        return AnthropicLLMProvider(
            api_key=config.api_key or "",
            model=config.model,
            base_url=config.base_url or "https://api.anthropic.com",
            temperature=config.temperature,
            timeout_s=config.timeout_s,
            max_tokens=config.max_tokens,
            extra_headers=config.extra_headers,
        )
    if config.provider == "gemini":
        return GeminiLLMProvider(
            api_key=config.api_key or "",
            model=config.model,
            base_url=config.base_url or "https://generativelanguage.googleapis.com",
            temperature=config.temperature,
            timeout_s=config.timeout_s,
            max_tokens=config.max_tokens,
            extra_headers=config.extra_headers,
        )
    raise ValueError(f"Unsupported LLM provider: {config.provider}")


def create_llm_client_from_env() -> LLMClientPort | None:
    """Build an ``LLMClientPort`` from environment variables (or ``None`` if unconfigured)."""
    raw_provider = os.environ.get("LLM_PROVIDER", "").strip().lower()
    timeout_s = float(os.environ.get("LLM_TIMEOUT_S", "30") or "30")
    max_tokens = int(os.environ.get("LLM_MAX_TOKENS", "2048") or "2048")

    if raw_provider == "noop":
        return NoopLLMProvider()

    if raw_provider == "openai_compatible":
        base_url = os.environ.get("LLM_BASE_URL", "").strip() or "https://api.openai.com/v1"
        return create_llm_client(
            LLMProviderConfig(
                provider="openai_compatible",
                base_url=base_url,
                api_key=os.environ.get("LLM_API_KEY", "").strip() or None,
                model=os.environ.get("LLM_MODEL", "").strip() or "gpt-4o-mini",
                timeout_s=timeout_s,
                max_tokens=max_tokens,
            )
        )

    if raw_provider == "anthropic":
        api_key = os.environ.get("LLM_API_KEY", "").strip() or os.environ.get("ANTHROPIC_API_KEY", "").strip()
        if not api_key:
            return None
        return create_llm_client(
            LLMProviderConfig(
                provider="anthropic",
                api_key=api_key,
                base_url=os.environ.get("LLM_BASE_URL", "").strip() or None,
                model=os.environ.get("LLM_MODEL", "").strip() or "claude-3-5-sonnet-latest",
                timeout_s=timeout_s,
                max_tokens=max_tokens,
            )
        )

    if raw_provider == "gemini" or (not raw_provider and os.environ.get("GEMINI_API_KEY", "").strip()):
        api_key = (
            os.environ.get("LLM_API_KEY", "").strip()
            or os.environ.get("GEMINI_API_KEY", "").strip()
        )
        if not api_key:
            return None
        model = (
            os.environ.get("LLM_MODEL", "").strip()
            or os.environ.get("GEMINI_MODEL", "").strip()
            or "gemini-2.5-flash"
        )
        raw_thoughts = os.environ.get("LLM_INCLUDE_THOUGHTS", "").strip().lower()
        include_thoughts: bool | None = None
        if raw_thoughts in {"false", "0", "no"}:
            include_thoughts = False
        elif raw_thoughts in {"true", "1", "yes"}:
            include_thoughts = True
        return GeminiLLMProvider(
            api_key=api_key,
            model=model,
            base_url=os.environ.get("LLM_BASE_URL", "").strip() or "https://generativelanguage.googleapis.com",
            timeout_s=timeout_s,
            max_tokens=max_tokens,
            include_thoughts=include_thoughts,
        )

    return None
