from __future__ import annotations

from typing import Any

from google import genai
from google.genai import types

from arimms_dp.agent.llm.port import LlmMessage, LlmPort, LlmToolCall, LlmTurn
from arimms_dp.agent.tools.base import ToolSpec


class GeminiFlashLlmProvider(LlmPort):
    """Gemini adapter strictly pinned to gemini-2.5-flash."""

    def __init__(self, api_key: str, model_name: str = "gemini-2.5-flash") -> None:
        if model_name != "gemini-2.5-flash":
            raise ValueError(f"Only gemini-2.5-flash is supported, got {model_name!r}")
        if not api_key.strip():
            raise ValueError("GeminiFlashLlmProvider requires a non-empty GEMINI_API_KEY")
        self.model_name = model_name
        self._client = genai.Client(api_key=api_key)

    @staticmethod
    def build_function_declarations(tools: list[ToolSpec]) -> list[types.FunctionDeclaration]:
        decls: list[types.FunctionDeclaration] = []
        for spec in tools:
            decls.append(
                types.FunctionDeclaration(
                    name=spec.name,
                    description=spec.description,
                    parameters_json_schema=spec.parameters_schema,
                )
            )
        return decls

    @staticmethod
    def _to_contents(messages: list[LlmMessage]) -> list[types.Content]:
        contents: list[types.Content] = []
        for msg in messages:
            if msg.role == "user":
                contents.append(types.Content(role="user", parts=[types.Part.from_text(text=msg.content or "")]))
            elif msg.role == "assistant":
                parts: list[types.Part] = []
                if msg.content:
                    parts.append(types.Part.from_text(text=msg.content))
                for tc in msg.tool_calls:
                    parts.append(
                        types.Part.from_function_call(name=tc.tool_name, args=dict(tc.args))
                    )
                if parts:
                    contents.append(types.Content(role="model", parts=parts))
            elif msg.role == "tool_result":
                resp: dict[str, Any] = msg.response_payload if msg.response_payload is not None else {"result": msg.content or ""}
                contents.append(
                    types.Content(
                        role="user",
                        parts=[
                            types.Part.from_function_response(
                                name=msg.tool_name or "tool",
                                response=resp,
                            )
                        ],
                    )
                )
        return contents

    async def complete(
        self,
        system_prompt: str,
        messages: list[LlmMessage],
        tools: list[ToolSpec],
    ) -> LlmTurn:
        tool_decls = self.build_function_declarations(tools)
        cfg = types.GenerateContentConfig(
            system_instruction=system_prompt,
            tools=[types.Tool(function_declarations=tool_decls)] if tool_decls else None,
            temperature=0.1,
            automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True),
        )
        response = await self._client.aio.models.generate_content(
            model=self.model_name,
            contents=self._to_contents(messages),
            config=cfg,
        )

        calls: list[LlmToolCall] = []
        for idx, fc in enumerate(response.function_calls or []):
            calls.append(
                LlmToolCall(
                    tool_name=str(fc.name),
                    args=dict(fc.args or {}),
                    call_id=getattr(fc, "id", None) or f"fc_{idx}",
                )
            )

        usage = getattr(response, "usage_metadata", None)
        prompt_toks = int(getattr(usage, "prompt_token_count", 0) or 0)
        comp_toks = int(getattr(usage, "candidates_token_count", 0) or 0)
        final_text = None if calls else (response.text or "")

        return LlmTurn(
            tool_calls=calls,
            final_text=final_text,
            prompt_tokens=prompt_toks,
            completion_tokens=comp_toks,
        )
