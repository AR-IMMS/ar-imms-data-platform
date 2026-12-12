from __future__ import annotations

from typing import Any

from arimms_dp.agent.contracts import ToolResponseEnvelope
from arimms_dp.agent.tools.base import ToolContext, ToolSpec, make_query_ref, missing_envelope


async def _handle_get_recent_changes(ctx: ToolContext, args: dict[str, Any]) -> ToolResponseEnvelope:
    _ = ctx
    asset_ref = str(args["asset_ref"])
    window_minutes = max(1, min(1440, int(args.get("window_minutes", 60))))
    qref = make_query_ref("get_recent_changes", {"asset_ref": asset_ref, "window_minutes": window_minutes})
    # Deliberately returns missing_data in MVP: never reads chaos-runner ground-truth/events logs.
    return missing_envelope(
        qref,
        "Change feed integration is deferred post-MVP (anti-leakage blocks chaos logs)",
    )


GET_RECENT_CHANGES_SPEC = ToolSpec(
    name="get_recent_changes",
    description="Inspect recent deployment/configuration changes on an asset_ref (MVP returns missing_data).",
    parameters_schema={
        "type": "object",
        "properties": {
            "asset_ref": {"type": "string"},
            "window_minutes": {"type": "integer", "minimum": 1, "maximum": 1440},
        },
        "required": ["asset_ref", "window_minutes"],
    },
    handler=_handle_get_recent_changes,
)
