from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from arimms_dp.agent.contracts import CoverageMetadata, TelemetryTargetHints, ToolResponseEnvelope
from arimms_dp.agent.tools.base import ToolContext, ToolSpec, make_query_ref, missing_envelope


def _series_matches_asset(metric_labels: dict[str, Any], hints: TelemetryTargetHints) -> bool:
    if hints.service_name:
        svc = metric_labels.get("service") or metric_labels.get("service_name")
        if svc != hints.service_name:
            return False
    if hints.container_name and metric_labels.get("container_name") != hints.container_name:
        return False
    if hints.host_name and metric_labels.get("host_name") != hints.host_name:
        return False
    return True


async def _handle_query_metrics(ctx: ToolContext, args: dict[str, Any]) -> ToolResponseEnvelope:
    asset_ref = str(args["asset_ref"])
    metric_id = str(args["metric_id"])
    start = str(args["start"])
    end = str(args["end"])
    step = str(args.get("step", "15s"))
    qref = make_query_ref("query_metrics", {"asset_ref": asset_ref, "metric_id": metric_id, "start": start, "end": end, "step": step})

    mdef = ctx.metric_defs.get(metric_id)
    if mdef is None:
        return missing_envelope(qref, f"Unknown MetricDefinition id {metric_id!r}")

    asset = ctx.asset_map.get(asset_ref)
    if asset is None or asset.telemetry is None:
        return missing_envelope(qref, f"No telemetry mapping for asset {asset_ref}")

    promql = str(mdef["spec"]["query"]).strip().replace("{{ .RateWindow }}", "1m")
    try:
        payload = await ctx.http_client.get_json(
            f"{ctx.settings.prometheus_url}/api/v1/query_range",
            params={"query": promql, "start": start, "end": end, "step": step},
        )
    except Exception as exc:
        return missing_envelope(qref, f"Prometheus query_range error: {exc}")

    all_series = payload.get("data", {}).get("result", [])
    matched = [s for s in all_series if _series_matches_asset(s.get("metric", {}), asset.telemetry)]
    if not matched:
        return missing_envelope(qref, f"No series matching {asset_ref} for {metric_id}")

    points = []
    for ts, val_str in matched[0].get("values", []):
        try:
            v = float(val_str)
            points.append((float(ts), v))
        except (TypeError, ValueError):
            continue

    if not points:
        return missing_envelope(qref, f"Empty numeric points for {asset_ref} / {metric_id}")

    latest_ts, latest_val = points[-1]
    staleness_s = max(0.0, round(float(ctx.now_epoch()) - latest_ts, 2))
    last_iso = datetime.fromtimestamp(latest_ts, tz=timezone.utc).isoformat()
    status = "stale" if staleness_s > float(ctx.settings.stale_threshold_s) else "ok"
    vals = [v for _, v in points]

    return ToolResponseEnvelope(
        data={
            "asset_ref": asset_ref,
            "metric_id": metric_id,
            "unit": mdef["spec"].get("unit"),
            "count": len(vals),
            "min": round(min(vals), 4),
            "max": round(max(vals), 4),
            "latest": round(latest_val, 4),
            "recent_points": [{"ts": t, "value": round(v, 4)} for t, v in points[-12:]],
        },
        coverage=CoverageMetadata(
            status=status,
            last_sample_at=last_iso,
            staleness_s=staleness_s,
            reason=f"Telemetry stale ({staleness_s}s)" if status == "stale" else None,
        ),
        truncated=len(points) > 12,
        query_ref=qref,
    )


QUERY_METRICS_SPEC = ToolSpec(
    name="query_metrics",
    description="Query a MetricDefinition YAML metric from Prometheus for a single asset_ref over [start, end].",
    parameters_schema={
        "type": "object",
        "properties": {
            "asset_ref": {"type": "string"},
            "metric_id": {"type": "string"},
            "start": {"type": "string"},
            "end": {"type": "string"},
            "step": {"type": "string", "enum": ["15s", "30s", "60s"]},
        },
        "required": ["asset_ref", "metric_id", "start", "end"],
    },
    handler=_handle_query_metrics,
)
