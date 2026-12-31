"""Unified multi-provider LLM client contracts (v1)."""

from __future__ import annotations

from typing import Any, Literal, Protocol

from pydantic import BaseModel, Field


class LLMToolCall(BaseModel):
    """Structured tool invocation proposed by an LLM."""

    call_id: str = Field(..., min_length=1)
    name: str = Field(..., min_length=1, max_length=64)
    arguments: dict[str, Any] = Field(default_factory=dict)
    thought_signature: str | None = Field(default=None)


class LLMMessage(BaseModel):
    """Provider-agnostic chat turn message."""

    role: Literal["system", "user", "assistant", "tool"]
    content: str = ""
    tool_call_id: str | None = None
    name: str | None = None
    tool_calls: list[LLMToolCall] = Field(default_factory=list)


class LLMToolSpec(BaseModel):
    """Read-only tool schema exposed to models supporting tool calling."""

    name: str = Field(..., min_length=1, max_length=64)
    description: str
    parameters_json_schema: dict[str, Any]


class LLMUsage(BaseModel):
    """Token consumption reported by a provider call."""

    prompt_tokens: int = Field(default=0, ge=0)
    completion_tokens: int = Field(default=0, ge=0)
    total_tokens: int = Field(default=0, ge=0)


class LLMResponse(BaseModel):
    """Normalized LLM response across OpenAI-compatible, Anthropic, and Gemini."""

    content: str = ""
    thinking: str = ""
    parsed_json: dict[str, Any] | None = None
    tool_calls: list[LLMToolCall] = Field(default_factory=list)
    finish_reason: Literal["stop", "tool_calls", "length", "error"] = "stop"
    model: str
    provider: str
    usage: LLMUsage = Field(default_factory=LLMUsage)
    latency_ms: int = Field(default=0, ge=0)


class LLMStreamChunk(BaseModel):
    """Normalized streaming chunk emitted by provider ``stream_with_tools`` adapters."""

    kind: Literal["thinking_delta", "text_delta", "tool_call", "done"]
    delta: str = ""
    tool_call: LLMToolCall | None = None
    response: LLMResponse | None = None


class LLMProviderConfig(BaseModel):
    """Configuration for instantiating an ``LLMClientPort`` adapter."""

    provider: Literal["openai_compatible", "gemini", "anthropic", "noop"] = "openai_compatible"
    model: str = "gpt-4o-mini"
    base_url: str | None = None
    api_key: str | None = None
    temperature: float = Field(default=0.1, ge=0.0, le=2.0)
    timeout_s: float = Field(default=30.0, gt=0.0, le=300.0)
    max_tokens: int = Field(default=2048, ge=64, le=32768)
    extra_headers: dict[str, str] = Field(default_factory=dict)


class LLMClientPort(Protocol):
    """Provider-agnostic interface for structured JSON synthesis and tool calling."""

    provider_name: str
    model_name: str

    def generate_structured(
        self,
        messages: list[LLMMessage],
        *,
        json_schema: dict[str, Any],
        schema_name: str,
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> LLMResponse: ...

    def generate_with_tools(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[LLMToolSpec],
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> LLMResponse: ...
