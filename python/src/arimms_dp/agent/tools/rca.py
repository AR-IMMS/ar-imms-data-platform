from __future__ import annotations

from datetime import datetime
from typing import Any

from arimms_dp.agent.contracts import CoverageMetadata, InvestigationContext, ToolResponseEnvelope
from arimms_dp.agent.tools.anomaly import compute_asset_anomaly_series
from arimms_dp.agent.tools.base import ToolContext, ToolSpec, make_query_ref
from arimms_dp.rca import create_ranker


def _parse_iso_ms(ts: str | None) -> int | None:
    if not ts:
        return None
    try:
        norm = ts.strip()
        if norm.endswith("Z"):
            norm = norm[:-1] + "+00:00"
        return int(round(datetime.fromisoformat(norm).timestamp() * 1000.0))
    except ValueError:
        return None


def map_asset_graph_edges_for_rca(ctx: InvestigationContext) -> list[dict[str, Any]]:
    mapped: list[dict[str, Any]] = []
    for edge in ctx.edges:
        if edge.kind == "depends_on":
            mapped.append({"src_entity_id": edge.src_asset_ref, "dst_entity_id": edge.dst_asset_ref, "kind": "calls", "weight": 1.0})
        elif edge.kind in ("runs_on", "contains"):
            mapped.append({"src_entity_id": edge.src_asset_ref, "dst_entity_id": edge.dst_asset_ref, "kind": "runs_on", "weight": 1.0})
        elif edge.kind == "powered_by":
            mapped.append({"src_entity_id": edge.src_asset_ref, "dst_entity_id": edge.dst_asset_ref, "kind": "powered_by", "weight": 0.5})
        elif edge.kind == "cooled_by":
            mapped.append({"src_entity_id": edge.src_asset_ref, "dst_entity_id": edge.dst_asset_ref, "kind": "cooled_by", "weight": 0.5})
    return mapped


async def _handle_get_rca_ranking(ctx: ToolContext, args: dict[str, Any]) -> ToolResponseEnvelope:
    inc = ctx.investigation_ctx
    incident_id = str(args.get("incident_id", inc.incident_id))
    requested_method = str(args.get("method", "topology_pagerank"))
    ranker_name = "onset_magnitude" if requested_method in ("onset_magnitude", "baro") else "topology_pagerank"
    qref = make_query_ref("get_rca_ranking", {"incident_id": incident_id, "method": requested_method})

    candidate_assets = sorted(
        set(inc.asset_refs) | set(inc.blast_radius_asset_refs) | {a.asset_ref for a in inc.assets}
    )[:25]

    scores_by_asset, summaries = await compute_asset_anomaly_series(ctx, candidate_assets, window_minutes=15)

    alert_starts = [_parse_iso_ms(a.starts_at) for a in inc.alerts if a.starts_at]
    valid_starts = [t for t in alert_starts if t is not None]
    onset_ts_ms = min(valid_starts) if valid_starts else int(round(float(ctx.now_epoch()) * 1000.0)) - 120_000

    # Ensure alerting assets with missing metrics still participate with modest alert-derived priors,
    # except availability-only signals which stay lower unless no metric evidence exists.
    sev_weight = {"CRITICAL": 4.0, "HIGH": 3.0, "MEDIUM": 2.0, "LOW": 1.0}
    for alert in inc.alerts:
        if alert.asset_ref and alert.asset_ref not in scores_by_asset:
            wt = sev_weight.get((alert.severity or "MEDIUM").upper(), 2.0)
            if alert.signal_class == "availability":
                wt *= 0.5
            ts = _parse_iso_ms(alert.starts_at) or onset_ts_ms
            scores_by_asset[alert.asset_ref] = [(ts, wt)]

    topo_edges = map_asset_graph_edges_for_rca(inc)
    ranker = create_ranker(ranker_name)
    ranked = ranker.rank(scores_by_asset, topo_edges, onset_ts_ms=onset_ts_ms, window_ms=120_000)

    total_score = sum(max(0.0, s) for _, s in ranked) or 1.0
    ranking = [
        {
            "rank": idx + 1,
            "asset_ref": asset_ref,
            "score": round(float(score), 6),
            "normalized_confidence": round(min(0.95, max(0.05, float(score) / total_score)), 4),
            "telemetry_summary": summaries.get(asset_ref, {"status": "missing_data"}),
        }
        for idx, (asset_ref, score) in enumerate(ranked[:10])
    ]

    cov_status = "ok" if any(v.get("status") == "ok" for v in summaries.values()) else "partial"
    return ToolResponseEnvelope(
        data={
            "incident_id": incident_id,
            "method": requested_method,
            "ranker_backend": ranker_name,
            "ranking": ranking,
        },
        coverage=CoverageMetadata(status=cov_status),
        truncated=False,
        query_ref=qref,
    )


GET_RCA_RANKING_SPEC = ToolSpec(
    name="get_rca_ranking",
    description="Rank candidate root-cause assets (by asset_ref) using arimms_dp RCA baselines over Asset Graph edges.",
    parameters_schema={
        "type": "object",
        "properties": {
            "incident_id": {"type": "string"},
            "method": {"type": "string", "enum": ["topology_pagerank", "onset_magnitude", "baro"]},
        },
        "required": ["incident_id"],
    },
    handler=_handle_get_rca_ranking,
)
