"""Shared 6-block arimms_dp pipeline running identically on IncidentSnapshotV1."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import math
from typing import Any

from arimms_dp.fusion import fuse_chronological_findings
from arimms_dp.logs.snapshot_scorer import score_snapshot_logs
from arimms_dp.metrics.snapshot_scorer import compute_feature_set_hash, score_snapshot_metrics
from arimms_dp.rca.pagerank import TopologyPageRankRanker
from arimms_dp.router import assess_freshness, infer_signal_profile
from arimms_dp.traces_events.snapshot_scorer import score_snapshot_traces_and_events
from contracts.v1 import EvidenceBundleV1, IncidentSnapshotV1


def _finding_causal_strength(finding: Any) -> float:
    """Return an unsaturated causal deviation weight for RCA ranking."""
    raw_z = getattr(finding, "causal_z", None)
    if raw_z is not None:
        z_val = float(raw_z)
        if math.isfinite(z_val) and z_val > 0.0:
            return math.log1p(min(z_val, 200.0))
    return max(0.5, float(getattr(finding, "score", 0.0)) * 3.0)


def _iso_to_ms(raw: str) -> int:
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def _latest_ts_by_asset(
    rows: list[dict[str, Any]],
    ts_keys: tuple[str, ...],
) -> dict[str, int]:
    """Return the maximum numeric timestamp (ms) observed per asset_ref."""
    latest: dict[str, int] = {}
    for row in rows:
        asset_ref = str(row.get("asset_ref") or "").strip()
        if not asset_ref:
            continue
        ts_val: int | None = None
        for key in ts_keys:
            raw = row.get(key)
            if raw is None or isinstance(raw, bool):
                continue
            try:
                parsed = float(raw)
            except (TypeError, ValueError):
                continue
            if math.isfinite(parsed) and parsed >= 0.0:
                ts_val = int(parsed)
                break
        if ts_val is not None:
            prev = latest.get(asset_ref)
            if prev is None or ts_val > prev:
                latest[asset_ref] = ts_val
    return latest


def _compute_lag_s(latest_ms: int | None, horizon_end_ms: int) -> float | None:
    """Compute horizon-relative staleness lag in seconds without wall-clock skew."""
    if latest_ms is None:
        return None
    return max(0.0, (horizon_end_ms - latest_ms) / 1000.0)


def run_arimms_dp(
    snapshot: IncidentSnapshotV1,
    *,
    metrics_meso: list[dict[str, Any]],
    metrics_macro_baseline: list[dict[str, Any]],
    logs_micro: list[dict[str, Any]],
    traces_micro: list[dict[str, Any]],
    change_events_meso: list[dict[str, Any]],
    top_k_rca: int = 3,
) -> EvidenceBundleV1:
    """Execute all 6 arimms_dp blocks over an immutable IncidentSnapshotV1.

    Used identically by Online ``ai-runtime`` and Offline ``Eval Harness`` to
    eliminate train/serve skew.
    """
    missing_data = list(snapshot.missing_sources)
    not_applicable: list[str] = []

    # Block 1: Asset-aware freshness routing (horizon-relative for online/offline parity).
    metrics_latest = _latest_ts_by_asset(metrics_meso, ("ts_ms", "timestamp_ms"))
    logs_latest = _latest_ts_by_asset(logs_micro, ("ts_ms", "timestamp_ms"))
    traces_latest = _latest_ts_by_asset(traces_micro, ("start_ts_ms", "ts_ms", "end_ts_ms"))
    staleness_s: dict[str, float] = {}

    for node in snapshot.asset_graph.nodes:
        profile = infer_signal_profile(node)
        freshness = assess_freshness(
            profile,
            metrics_lag_s=_compute_lag_s(metrics_latest.get(node.ref), snapshot.horizons.meso.end_ms),
            logs_lag_s=_compute_lag_s(logs_latest.get(node.ref), snapshot.horizons.micro.end_ms),
            traces_lag_s=_compute_lag_s(traces_latest.get(node.ref), snapshot.horizons.micro.end_ms),
        )
        for mod, state in freshness.items():
            key = f"{node.ref}:{mod}"
            if state.status == "not_applicable":
                not_applicable.append(key)
            elif state.status == "missing_data":
                missing_data.append(key)
                if state.lag_seconds is not None:
                    staleness_s[key] = round(state.lag_seconds, 2)

    # Block 2: Metrics vs T-24h macro baseline.
    metric_findings, metric_notes = score_snapshot_metrics(
        metrics_meso,
        metrics_macro_baseline,
        snapshot_id=snapshot.snapshot_id,
        artifact_uri=snapshot.artifacts.metrics_meso_uri,
    )
    missing_data.extend(metric_notes)

    # Block 3: Drain3 logs (60s/5m burst + 1s onset_at, strictly pre-fault baseline).
    log_findings = score_snapshot_logs(
        logs_micro,
        snapshot_id=snapshot.snapshot_id,
        artifact_uri=snapshot.artifacts.logs_micro_uri,
        t_true_start_ms=snapshot.t_true_start_ms,
    )

    # Block 4: Optional traces RED/self-time + change events (strictly pre-fault baseline).
    trace_event_findings = score_snapshot_traces_and_events(
        traces_micro,
        change_events_meso,
        snapshot_id=snapshot.snapshot_id,
        traces_uri=snapshot.artifacts.traces_micro_uri,
        events_uri=snapshot.artifacts.change_events_meso_uri,
        t_true_start_ms=snapshot.t_true_start_ms,
    )

    # Block 5: Chronological Fusion + time-window maintenance filter.
    all_findings = fuse_chronological_findings(
        [*metric_findings, *log_findings, *trace_event_findings],
        maintenance_windows=snapshot.maintenance_windows,
    )

    # Block 6: Topology-aware PageRank RCA (excludes maintenance-suppressed findings).
    active_findings = [f for f in all_findings if f.suppressed is None and f.signal_type != "event"]
    entity_scores: dict[str, list[tuple[int, float]]] = defaultdict(list)
    evidence_by_asset: dict[str, list[str]] = defaultdict(list)
    onset_candidates: list[int] = []

    for f in active_findings:
        ts_ms = _iso_to_ms(f.onset_at)
        onset_candidates.append(ts_ms)
        entity_scores[f.asset_ref].append((ts_ms, _finding_causal_strength(f)))
        if f.evidence is not None:
            evidence_by_asset[f.asset_ref].append(f.evidence.query_ref)

    edges = [
        {
            "src_entity_id": e.src_ref,
            "dst_entity_id": e.dst_ref,
            "kind": e.kind,
            "weight": e.weight,
        }
        for e in snapshot.asset_graph.edges
    ]

    hypotheses: list[dict[str, Any]] = []
    if entity_scores:
        ranker = TopologyPageRankRanker()
        ranked = ranker.rank(
            dict(entity_scores),
            edges,
            onset_ts_ms=min(onset_candidates) if onset_candidates else snapshot.t_true_start_ms,
            include_uninstrumented=True,
        )
        for root_ref, confidence in ranked[: max(1, top_k_rca)]:
            direct_refs = evidence_by_asset.get(root_ref, [])
            if not direct_refs:
                # Ancestor/cooling node inherits evidence pointers from active descendants.
                direct_refs = [
                    q for refs in evidence_by_asset.values() for q in refs[:2]
                ][:3]
            hypotheses.append(
                {
                    "root_asset_ref": root_ref,
                    "confidence": round(min(1.0, max(0.0, confidence)), 4),
                    "summary": f"Ranked root-cause candidate {root_ref} via 4-edge topology PageRank.",
                    "evidence_refs": direct_refs,
                }
            )

    ext: dict[str, Any] = {"feature_set_hash": compute_feature_set_hash()}
    if staleness_s:
        ext["staleness_s"] = staleness_s

    return EvidenceBundleV1(
        incident_id=snapshot.incident_id,
        snapshot_id=snapshot.snapshot_id,
        findings=all_findings,
        rca_hypotheses=hypotheses,
        missing_data=sorted(set(missing_data)),
        not_applicable=sorted(set(not_applicable)),
        ext=ext,
    )
