from __future__ import annotations

from datetime import datetime
from typing import Any

from arimms_dp.agent.contracts import CoverageMetadata, ToolResponseEnvelope
from arimms_dp.agent.tools.base import ToolContext, ToolSpec, escape_promql_value, make_query_ref, missing_envelope


def _iso_to_epoch_s(iso_str: str) -> int:
    s = iso_str.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    return int(datetime.fromisoformat(s).timestamp())


async def _handle_query_traces(ctx: ToolContext, args: dict[str, Any]) -> ToolResponseEnvelope:
    service = str(args["service"])
    start = str(args["start"])
    end = str(args["end"])
    status = args.get("status")
    limit = max(1, min(20, int(args.get("limit", 10))))
    qref = make_query_ref("query_traces", {"service": service, "start": start, "end": end, "status": status, "limit": limit})

    safe_svc = escape_promql_value(service)
    tag_expr = f'service.name="{safe_svc}"'
    if status == "error":
        tag_expr = f'{tag_expr} status=error'
    elif status == "ok":
        tag_expr = f'{tag_expr} status=ok'

    try:
        params = {
            "q": f"{{{tag_expr}}}",
            "start": _iso_to_epoch_s(start),
            "end": _iso_to_epoch_s(end),
            "limit": limit,
        }
        payload = await ctx.http_client.get_json(f"{ctx.settings.tempo_url}/api/search", params=params)
    except Exception as exc:
        return missing_envelope(qref, f"Tempo search error: {exc}")

    traces = payload.get("traces", [])
    if not traces:
        return missing_envelope(qref, f"No traces found in Tempo for service={service}")

    summaries = [
        {
            "trace_id": t.get("traceID"),
            "root_service": t.get("rootServiceName"),
            "root_span": t.get("rootTraceName"),
            "duration_ms": t.get("durationMs"),
            "start_time_unix_nano": t.get("startTimeUnixNano"),
        }
        for t in traces[:limit]
    ]
    return ToolResponseEnvelope(
        data={"service": service, "count": len(summaries), "traces": summaries},
        coverage=CoverageMetadata(status="ok"),
        truncated=len(traces) > limit,
        query_ref=qref,
    )


QUERY_TRACES_SPEC = ToolSpec(
    name="query_traces",
    description="Search Tempo distributed traces for a service over [start, end], optionally filtered by status (ok|error).",
    parameters_schema={
        "type": "object",
        "properties": {
            "service": {"type": "string"},
            "start": {"type": "string"},
            "end": {"type": "string"},
            "status": {"type": "string", "enum": ["ok", "error"]},
            "limit": {"type": "integer", "minimum": 1, "maximum": 20},
        },
        "required": ["service", "start", "end"],
    },
    handler=_handle_query_traces,
)
