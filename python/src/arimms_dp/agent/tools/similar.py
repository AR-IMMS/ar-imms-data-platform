from __future__ import annotations

from typing import Any

from arimms_dp.agent.contracts import ToolResponseEnvelope
from arimms_dp.agent.tools.base import ToolContext, ToolSpec, make_query_ref, missing_envelope


async def _handle_get_similar_incidents(ctx: ToolContext, args: dict[str, Any]) -> ToolResponseEnvelope:
    _ = ctx
    incident_id = str(args["incident_id"])
    k = max(1, min(3, int(args.get("k", 3))))
    qref = make_query_ref("get_similar_incidents", {"incident_id": incident_id, "k": k})
    return missing_envelope(
        qref,
        "Historical episode similarity lookup is scheduled for Phase 4 Learn write-back",
    )


GET_SIMILAR_INCIDENTS_SPEC = ToolSpec(
    name="get_similar_incidents",
    description="Look up similar historical resolved incidents (enabled in Phase 4 Learn write-back).",
    parameters_schema={
        "type": "object",
        "properties": {
            "incident_id": {"type": "string"},
            "k": {"type": "integer", "minimum": 1, "maximum": 3},
        },
        "required": ["incident_id"],
    },
    handler=_handle_get_similar_incidents,
)
