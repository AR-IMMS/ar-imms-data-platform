"""Pre/Post tool hooks enforcing read-only boundaries, scopes, redaction, and truncation."""

from __future__ import annotations

import json
import re
import time
from typing import Any

from contracts.v1 import ToolContextV1, ToolPolicyV1, ToolResultV1

_SECRET_PATTERNS = (
    re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._\-+/=]{8,}"),
    re.compile(r"(?i)((?:api[_-]?key|token|secret|password|passwd|dsn)\s*[=:]\s*)['\"]?[^\s'\",;&}]{4,}['\"]?"),
    re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----"),
)
_SENSITIVE_ARG_KEY_RE = re.compile(r"(?i)(token|secret|password|passwd|api_?key|authorization|dsn)")


def redact_secrets(value: Any) -> Any:
    """Recursively redact secrets, bearer tokens, and private keys from arbitrary values."""
    if isinstance(value, str):
        out = value
        out = _SECRET_PATTERNS[0].sub(r"\1[REDACTED]", out)
        out = _SECRET_PATTERNS[1].sub(r"\1[REDACTED]", out)
        out = _SECRET_PATTERNS[2].sub("[REDACTED_PRIVATE_KEY]", out)
        return out
    if isinstance(value, dict):
        return {
            str(k): ("[REDACTED]" if _SENSITIVE_ARG_KEY_RE.search(str(k)) else redact_secrets(v))
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [redact_secrets(item) for item in value]
    return value


class PreToolHook:
    """Validates tool permissions, read-only mode, call caps, asset scope, and deadline."""

    def check(
        self,
        tool_name: str,
        arguments: dict[str, Any],
        policy: ToolPolicyV1,
        context: ToolContextV1,
        call_counts: dict[str, int],
    ) -> tuple[bool, str | None, str | None]:
        """Return ``(allowed, error_code, error_message)`` before tool execution."""
        if policy.access_mode != "read_only":
            return False, "POLICY_DENIED", f"Tool '{tool_name}' is not read_only."

        if time.monotonic() >= context.deadline_ts:
            return False, "TIMEOUT", f"Deadline exceeded before invoking '{tool_name}'."

        used = call_counts.get(tool_name, 0)
        if used >= policy.max_calls_per_run:
            return (
                False,
                "POLICY_DENIED",
                f"Per-run call limit ({policy.max_calls_per_run}) reached for '{tool_name}'.",
            )

        if policy.required_permissions and context.allowed_permissions:
            granted = set(context.allowed_permissions)
            missing = [p for p in policy.required_permissions if p not in granted]
            if missing:
                return (
                    False,
                    "POLICY_DENIED",
                    f"Missing permission(s) {missing} for tool '{tool_name}'.",
                )

        if context.allowed_asset_refs is not None:
            allowed_set = set(context.allowed_asset_refs)
            requested: list[str] = []
            single = arguments.get("asset_ref")
            if isinstance(single, str) and single.strip():
                requested.append(single.strip())
            multi = arguments.get("asset_refs")
            if isinstance(multi, list):
                requested.extend(str(a).strip() for a in multi if str(a).strip())
            denied = [ref for ref in requested if ref not in allowed_set]
            if denied:
                return (
                    False,
                    "POLICY_DENIED",
                    f"Asset scope violation for '{tool_name}': {denied} not in allowed_asset_refs.",
                )

        return True, None, None


class PostToolHook:
    """Redacts secrets and bounds payload size after tool execution."""

    def process(self, result: ToolResultV1, policy: ToolPolicyV1) -> ToolResultV1:
        redacted_data = redact_secrets(result.data)
        redacted_err = redact_secrets(result.error_message) if result.error_message else None
        truncated = result.truncated

        if redacted_data is not None:
            serialized = json.dumps(redacted_data, ensure_ascii=False, default=str)
            if len(serialized) > policy.max_output_chars:
                redacted_data = {
                    "truncated": True,
                    "original_chars": len(serialized),
                    "preview": serialized[: policy.max_output_chars],
                }
                truncated = True

        return result.model_copy(
            update={
                "data": redacted_data,
                "error_message": str(redacted_err) if redacted_err else None,
                "truncated": truncated,
            }
        )
