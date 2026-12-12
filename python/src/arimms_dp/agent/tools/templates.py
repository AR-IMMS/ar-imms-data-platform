from __future__ import annotations

from collections import Counter
from datetime import datetime, timedelta, timezone
from typing import Any

from arimms_dp.agent.contracts import CoverageMetadata, ToolResponseEnvelope
from arimms_dp.agent.tools.base import ToolContext, ToolSpec, make_query_ref, missing_envelope
from arimms_dp.agent.tools.logs import fetch_loki_lines
from arimms_dp.enrich.drain import mine_templates_invariant


async def _handle_get_log_templates(ctx: ToolContext, args: dict[str, Any]) -> ToolResponseEnvelope:
    asset_ref = str(args["asset_ref"])
    window_min = max(1, min(60, int(args.get("window_minutes", 15))))
    qref = make_query_ref("get_log_templates", {"asset_ref": asset_ref, "window_minutes": window_min})

    end_dt = datetime.fromtimestamp(float(ctx.now_epoch()), tz=timezone.utc)
    start_dt = end_dt - timedelta(minutes=window_min)
    lines, err = await fetch_loki_lines(
        ctx,
        asset_ref,
        start=start_dt.isoformat(),
        end=end_dt.isoformat(),
        limit=200,
    )
    if err is not None or lines is None:
        return missing_envelope(qref, err or "Loki unavailable")
    if not lines:
        return missing_envelope(qref, f"No logs in past {window_min}m for {asset_ref}")

    raw_messages = [item["line"] for item in lines]
    mined = mine_templates_invariant(raw_messages)
    counts = Counter((m.template_id, m.pattern) for m in mined)
    templates = [
        {"template_id": tid, "pattern": pat[:200], "count": cnt}
        for (tid, pat), cnt in counts.most_common(15)
    ]

    return ToolResponseEnvelope(
        data={"asset_ref": asset_ref, "total_lines": len(raw_messages), "templates": templates},
        coverage=CoverageMetadata(status="ok"),
        truncated=len(counts) > 15,
        query_ref=qref,
    )


GET_LOG_TEMPLATES_SPEC = ToolSpec(
    name="get_log_templates",
    description="Cluster recent logs for an asset_ref with invariant Drain3 templates (sha256_12 IDs).",
    parameters_schema={
        "type": "object",
        "properties": {
            "asset_ref": {"type": "string"},
            "window_minutes": {"type": "integer", "minimum": 1, "maximum": 60},
        },
        "required": ["asset_ref", "window_minutes"],
    },
    handler=_handle_get_log_templates,
)
