from __future__ import annotations

from typing import Any

from arimms_dp.agent.contracts import CoverageMetadata, TelemetryTargetHints, ToolResponseEnvelope
from arimms_dp.agent.tools.base import ToolContext, ToolSpec, make_query_ref, missing_envelope


def escape_logql_str(val: str) -> str:
    return val.replace("\\", "\\\\").replace('"', '\\"').replace("`", "")


def build_loki_selector(hints: TelemetryTargetHints) -> str | None:
    if hints.service_name:
        return f'{{service_name="{escape_logql_str(hints.service_name)}"}}'
    if hints.container_name:
        return f'{{container_name="{escape_logql_str(hints.container_name)}"}}'
    if hints.host_name:
        return f'{{host_name="{escape_logql_str(hints.host_name)}"}}'
    return None


async def fetch_loki_lines(
    ctx: ToolContext,
    asset_ref: str,
    start: str,
    end: str,
    contains: str | None = None,
    limit: int = 50,
) -> tuple[list[dict[str, str]] | None, str | None]:
    asset = ctx.asset_map.get(asset_ref)
    if asset is None or asset.telemetry is None:
        return None, f"No telemetry mapping for asset {asset_ref}"
    selector = build_loki_selector(asset.telemetry)
    if selector is None:
        return None, f"No log stream selector labels for asset {asset_ref}"

    logql = selector
    if contains:
        logql = f'{selector} |= "{escape_logql_str(contains[:256])}"'

    bounded_limit = max(1, min(200, int(limit)))
    try:
        payload = await ctx.http_client.get_json(
            f"{ctx.settings.loki_url}/loki/api/v1/query_range",
            params={
                "query": logql,
                "start": start,
                "end": end,
                "limit": bounded_limit,
                "direction": "backward",
            },
        )
    except Exception as exc:
        return None, f"Loki query_range error: {exc}"

    lines: list[dict[str, str]] = []
    for stream in payload.get("data", {}).get("result", []):
        for ts_ns, raw_line in stream.get("values", []):
            lines.append({"ts_ns": str(ts_ns), "line": str(raw_line)[:300]})
    return lines[:bounded_limit], None


async def _handle_query_logs(ctx: ToolContext, args: dict[str, Any]) -> ToolResponseEnvelope:
    asset_ref = str(args["asset_ref"])
    start = str(args["start"])
    end = str(args["end"])
    contains = args.get("contains")
    limit = max(1, min(200, int(args.get("limit", 50))))
    qref = make_query_ref("query_logs", {"asset_ref": asset_ref, "start": start, "end": end, "contains": contains, "limit": limit})

    lines, err = await fetch_loki_lines(ctx, asset_ref, start, end, contains=contains, limit=limit)
    if err is not None or lines is None:
        return missing_envelope(qref, err or "Loki unavailable")

    if not lines:
        return missing_envelope(qref, f"No logs matched for {asset_ref} in [{start}, {end}]")

    return ToolResponseEnvelope(
        data={"asset_ref": asset_ref, "count": len(lines), "lines": lines[:20]},
        coverage=CoverageMetadata(status="ok"),
        truncated=len(lines) > 20,
        query_ref=qref,
    )


QUERY_LOGS_SPEC = ToolSpec(
    name="query_logs",
    description="Read recent log lines from Loki for an asset_ref within [start, end], optionally filtered by substring.",
    parameters_schema={
        "type": "object",
        "properties": {
            "asset_ref": {"type": "string"},
            "start": {"type": "string"},
            "end": {"type": "string"},
            "contains": {"type": "string", "maxLength": 256},
            "limit": {"type": "integer", "minimum": 1, "maximum": 200},
        },
        "required": ["asset_ref", "start", "end"],
    },
    handler=_handle_query_logs,
)
