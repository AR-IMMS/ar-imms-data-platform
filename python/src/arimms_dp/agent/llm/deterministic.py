from __future__ import annotations

import json

from arimms_dp.agent.llm.port import LlmMessage, LlmPort, LlmTurn
from arimms_dp.agent.tools.base import ToolSpec


class DeterministicLlmProvider(LlmPort):
    """Offline deterministic fallback when GEMINI_API_KEY is absent."""

    model_name = "deterministic-baseline-v1"

    async def complete(
        self,
        system_prompt: str,
        messages: list[LlmMessage],
        tools: list[ToolSpec],
    ) -> LlmTurn:
        _ = system_prompt, messages, tools
        return LlmTurn(
            tool_calls=[],
            final_text=json.dumps({"hypotheses": []}),
            prompt_tokens=0,
            completion_tokens=0,
        )
