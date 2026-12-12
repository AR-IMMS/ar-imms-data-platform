from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import numpy as np

from arimms_dp.agent.contracts import CoverageMetadata, TelemetryTargetHints, ToolResponseEnvelope
from arimms_dp.agent.tools.base import ToolContext, ToolSpec, make_query_ref, missing_envelope
from arimms_dp.agent.tools.metrics import _series_matches_asset
from arimms_dp.detectors import create_detector


def _candidate_metric_ids(hints: TelemetryTargetHints) -> list[str]:
    if hints.service_name:
        return ["service.red.latency_p95_ms", "service.red.error_rate"]
    if hints.container_name:
        return ["container.cpu.utilization", "container.memory.utilization"]
    if hints.host_name:
        return ["host.cpu.utilization"]
    return []


async def compute_asset_anomaly_series(
    ctx: ToolContext,
    asset_refs: list[str],
    window_minutes: int,
) -> tuple[dict[str, list[tuple[int, float]]], dict[str, dict[str, Any]]]:
    end_dt = datetime.fromtimestamp(float(ctx.now_epoch()), tz=timezone.utc)
    start_dt = end_dt - timedelta(minutes=window_minutes)
    start_iso = start_dt.isoformat()
    end_iso = end_dt.isoformat()

    series_by_asset: dict[str, list[tuple[int, float]]] = {}
    summaries: dict[str, dict[str, Any]] = {}
    metric_cache: dict[str, list[dict[str, Any]]] = {}

    for asset_ref in asset_refs[:25]:
        asset = ctx.asset_map.get(asset_ref)
        if asset is None or asset.telemetry is None:
            summaries[asset_ref] = {"status": "missing_data", "peak_score": 0.0, "latest_score": 0.0}
            continue
        candidate_ids = [mid for mid in _candidate_metric_ids(asset.telemetry) if mid in ctx.metric_defs]
        if not candidate_ids:
            summaries[asset_ref] = {"status": "missing_data", "peak_score": 0.0, "latest_score": 0.0}
            continue

        # Collect aligned value arrays per metric for this asset
        ts_union: set[int] = set()
        per_metric: list[dict[int, float]] = []
        used_names: list[str] = []

        for mid in candidate_ids:
            if mid not in metric_cache:
                promql = str(ctx.metric_defs[mid]["spec"]["query"]).strip().replace("{{ .RateWindow }}", "1m")
                try:
                    resp = await ctx.http_client.get_json(
                        f"{ctx.settings.prometheus_url}/api/v1/query_range",
                        params={"query": promql, "start": start_iso, "end": end_iso, "step": "15s"},
                    )
                    metric_cache[mid] = resp.get("data", {}).get("result", [])
                except Exception:
                    metric_cache[mid] = []

            matched = [s for s in metric_cache[mid] if _series_matches_asset(s.get("metric", {}), asset.telemetry)]
            if not matched:
                continue
            pts: dict[int, float] = {}
            for ts_raw, val_str in matched[0].get("values", []):
                try:
                    ts_ms = int(round(float(ts_raw) * 1000.0))
                    pts[ts_ms] = float(val_str)
                    ts_union.add(ts_ms)
                except (TypeError, ValueError):
                    continue
            if pts:
                per_metric.append(pts)
                used_names.append(mid)

        if not per_metric or not ts_union:
            summaries[asset_ref] = {"status": "missing_data", "peak_score": 0.0, "latest_score": 0.0}
            continue

        sorted_ts = sorted(ts_union)
        X = np.full((len(sorted_ts), len(per_metric)), np.nan, dtype=np.float64)
        for row_i, t in enumerate(sorted_ts):
            for col_j, pts in enumerate(per_metric):
                if t in pts:
                    X[row_i, col_j] = pts[t]

        split_idx = max(1, len(sorted_ts) // 2)
        det = create_detector("robust_zscore")
        det.fit(X[:split_idx], used_names)
        scores = det.score(X)
        scored_pts = [(sorted_ts[i], round(float(scores[i]), 4)) for i in range(len(sorted_ts))]
        series_by_asset[asset_ref] = scored_pts
        summaries[asset_ref] = {
            "status": "ok",
            "metrics_used": used_names,
            "peak_score": round(float(np.max(scores)), 4),
            "latest_score": round(float(scores[-1]), 4),
            "points": len(scored_pts),
        }

    return series_by_asset, summaries


async def _handle_get_anomaly_scores(ctx: ToolContext, args: dict[str, Any]) -> ToolResponseEnvelope:
    asset_refs = [str(r) for r in args.get("asset_refs", [])[:25]]
    window_minutes = max(1, min(60, int(args.get("window_minutes", 15))))
    qref = make_query_ref("get_anomaly_scores", {"asset_refs": asset_refs, "window_minutes": window_minutes})

    _, summaries = await compute_asset_anomaly_series(ctx, asset_refs, window_minutes)
    ok_count = sum(1 for v in summaries.values() if v.get("status") == "ok")
    if ok_count == 0:
        return missing_envelope(qref, "No telemetry series available to compute anomaly scores")

    cov_status = "ok" if ok_count == len(asset_refs) else "partial"
    return ToolResponseEnvelope(
        data={"window_minutes": window_minutes, "scores": summaries},
        coverage=CoverageMetadata(status=cov_status),
        truncated=False,
        query_ref=qref,
    )


GET_ANOMALY_SCORES_SPEC = ToolSpec(
    name="get_anomaly_scores",
    description="Compute robust z-score anomaly scores from Prometheus time series for up to 25 asset_refs.",
    parameters_schema={
        "type": "object",
        "properties": {
            "asset_refs": {"type": "array", "items": {"type": "string"}, "minItems": 1, "maxItems": 25},
            "window_minutes": {"type": "integer", "minimum": 1, "maximum": 60},
        },
        "required": ["asset_refs", "window_minutes"],
    },
    handler=_handle_get_anomaly_scores,
)
