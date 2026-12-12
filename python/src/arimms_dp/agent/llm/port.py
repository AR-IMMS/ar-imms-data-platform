from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Literal

from arimms_dp.agent.tools.base import ToolSpec


@dataclass(frozen=True)
class LlmToolCall:
    tool_name: str
    args: dict[str, Any]
    call_id: str | None = None


@dataclass(frozen=True)
class LlmMessage:
    role: Literal["user", "assistant", "tool_result"]
    content: str | None = None
    tool_calls: list[LlmToolCall] = field(default_factory=list)
    tool_name: str | None = None
    response_payload: dict[str, Any] | None = None


@dataclass(frozen=True)
class LlmTurn:
    tool_calls: list[LlmToolCall] = field(default_factory=list)
    final_text: str | None = None
    prompt_tokens: int = 0
    completion_tokens: int = 0


class LlmPort(ABC):
    model_name: str

    @abstractmethod
    async def complete(
        self,
        system_prompt: str,
        messages: list[LlmMessage],
        tools: list[ToolSpec],
    ) -> LlmTurn:
        """Advance the bounded read-only investigation by one LLM turn."""
