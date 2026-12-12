from __future__ import annotations

from collections import deque
from typing import Iterable

from arimms_dp.agent.llm.port import LlmMessage, LlmPort, LlmTurn
from arimms_dp.agent.tools.base import ToolSpec


class ScriptedLlmProvider(LlmPort):
    """Deterministic test double returning pre-recorded LlmTurns."""

    def __init__(self, turns: Iterable[LlmTurn], model_name: str = "scripted-test-llm") -> None:
        self.model_name = model_name
        self._turns: deque[LlmTurn] = deque(turns)
        self.calls: list[list[LlmMessage]] = []

    async def complete(
        self,
        system_prompt: str,
        messages: list[LlmMessage],
        tools: list[ToolSpec],
    ) -> LlmTurn:
        _ = system_prompt, tools
        self.calls.append(list(messages))
        if not self._turns:
            return LlmTurn(tool_calls=[], final_text='{"hypotheses": []}')
        return self._turns.popleft()
