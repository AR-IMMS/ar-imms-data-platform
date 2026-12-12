from __future__ import annotations

import pytest

from arimms_dp.agent.llm import (
    DeterministicLlmProvider,
    GeminiFlashLlmProvider,
    LlmMessage,
    LlmTurn,
    ScriptedLlmProvider,
)
from arimms_dp.agent.tools.health import GET_ASSET_HEALTH_SPEC


def test_gemini_provider_enforces_model_and_builds_declarations():
    with pytest.raises(ValueError, match="gemini-2.5-flash"):
        GeminiFlashLlmProvider(api_key="test-key", model_name="gemini-1.5-pro")

    with pytest.raises(ValueError, match="GEMINI_API_KEY"):
        GeminiFlashLlmProvider(api_key="", model_name="gemini-2.5-flash")

    provider = GeminiFlashLlmProvider(api_key="dummy-nonempty-key", model_name="gemini-2.5-flash")
    decls = provider.build_function_declarations([GET_ASSET_HEALTH_SPEC])
    assert len(decls) == 1
    assert decls[0].name == "get_asset_health"


@pytest.mark.asyncio
async def test_deterministic_and_scripted_providers():
    det = DeterministicLlmProvider()
    turn = await det.complete("sys", [LlmMessage(role="user", content="hi")], [])
    assert turn.final_text is not None
    assert turn.tool_calls == []

    scr = ScriptedLlmProvider([LlmTurn(final_text='{"hypotheses": []}', prompt_tokens=10, completion_tokens=5)])
    t2 = await scr.complete("sys", [LlmMessage(role="user", content="hi")], [])
    assert t2.prompt_tokens == 10
    assert len(scr.calls) == 1
