from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from arimms_dp.agent.contracts import CoverageMetadata, TelemetryTargetHints, ToolResponseEnvelope
from arimms_dp.agent.tools.base import (
    ToolContext,
    ToolSpec,
    escape_promql_value,
    make_query_ref,
    missing_envelope,
)


def _health_promql_for_target(telemetry: TelemetryTargetHints) -> tuple[str, str] | None:
    if telemetry.service_name:
        svc = escape_promql_value(telemetry.service_name)
        return (
            f'max(timestamp(traces_spanmetrics_calls_total{{service="{svc}"}})) '
            f'or max(timestamp(traces_spanmetrics_calls_total{{service_name="{svc}"}}))',
            "service.red.rps",
        )
    if telemetry.container_name:
        cname = escape_promql_value(telemetry.container_name)
        return f'max(timestamp(container_cpu_utilization_ratio{{container_name="{cname}"}}))', "container.cpu.utilization"
    if telemetry.host_name:
        hname = escape_promql_value(telemetry.host_name)
        return f'max(timestamp(system_cpu_time_seconds_total{{host_name="{hname}"}}))', "host.cpu.utilization"
    return None


async def _handle_get_asset_health(ctx: ToolContext, args: dict[str, Any]) -> ToolResponseEnvelope:
    asset_ref = str(args["asset_ref"])
    qref = make_query_ref("get_asset_health", {"asset_ref": asset_ref})
    asset = ctx.asset_map.get(asset_ref)
    if asset is None or asset.telemetry is None:
        return missing_envelope(qref, f"No telemetry target mapping registered for {asset_ref}")

    probe = _health_promql_for_target(asset.telemetry)
    if probe is None:
        return missing_envelope(qref, f"No telemetry labels available on {asset_ref}")

    promql, signal = probe
    try:
        payload = await ctx.http_client.get_json(
            f"{ctx.settings.prometheus_url}/api/v1/query",
            params={"query": promql},
        )
    except Exception as exc:
        return missing_envelope(qref, f"Prometheus query error: {exc}")

    results = payload.get("data", {}).get("result", [])
    if not results:
        return missing_envelope(qref, f"No recent Prometheus samples for {asset_ref} ({signal})")

    val_pair = results[0].get("value") or []
    if len(val_pair) < 2:
        return missing_envelope(qref, f"Empty sample value for {asset_ref}")

    try:
        sample_epoch = float(val_pair[1])
    except (TypeError, ValueError):
        return missing_envelope(qref, f"Unparseable sample timestamp for {asset_ref}")

    now_ep = float(ctx.now_epoch())
    staleness_s = max(0.0, round(now_ep - sample_epoch, 2))
    last_iso = datetime.fromtimestamp(sample_epoch, tz=timezone.utc).isoformat()
    is_stale = staleness_s > float(ctx.settings.stale_threshold_s)
    status = "stale" if is_stale else "ok"
    reason = f"Last telemetry sample is {staleness_s}s old (>{ctx.settings.stale_threshold_s}s)" if is_stale else None

    return ToolResponseEnvelope(
        data={
            "asset_ref": asset_ref,
            "signal": signal,
            "healthy_telemetry": not is_stale,
            "last_sample_at": last_iso,
            "staleness_s": staleness_s,
        },
        coverage=CoverageMetadata(
            status=status,
            last_sample_at=last_iso,
            staleness_s=staleness_s,
            reason=reason,
        ),
        truncated=False,
        query_ref=qref,
    )


GET_ASSET_HEALTH_SPEC = ToolSpec(
    name="get_asset_health",
    description="Check telemetry freshness (>90s => stale) and last sample timestamp for an asset_ref.",
    parameters_schema={
        "type": "object",
        "properties": {"asset_ref": {"type": "string"}},
        "required": ["asset_ref"],
    },
    handler=_handle_get_asset_health,
)
