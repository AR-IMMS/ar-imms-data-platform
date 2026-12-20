"""Block 4: Optional trace RED and deploy/change event scoring over IncidentSnapshotV1."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

import numpy as np

from arimms_dp.fusion import normalize_score
from contracts.common import EvidenceRef
from contracts.v1 import AnomalyFindingV1


def _ms_to_iso(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def score_snapshot_traces_and_events(
    trace_rows: list[dict[str, Any]],
    change_events: list[dict[str, Any]],
    *,
    snapshot_id: str,
    traces_uri: str | None = None,
    events_uri: str | None = None,
    error_rate_threshold: float = 0.05,
    p95_ms_threshold: float = 500.0,
) -> list[AnomalyFindingV1]:
    """Emit trace RED anomalies (when traces exist) and contextual change events."""
    findings: list[AnomalyFindingV1] = []
    by_asset: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in trace_rows:
        by_asset[str(row.get("asset_ref") or "unknown")].append(row)

    trace_base = traces_uri or f"snapshot://{snapshot_id}/traces_micro.parquet"
    for asset_ref, spans in sorted(by_asset.items()):
        spans.sort(key=lambda s: int(s.get("start_ts_ms") or 0))
        err_spans = [
            s
            for s in spans
            if str(s.get("status_code") or "").upper() == "STATUS_CODE_ERROR"
            or int(s.get("http_status") or 0) >= 500
        ]
        err_rate = len(err_spans) / max(1, len(spans))
        durations = np.asarray([float(s.get("duration_ms") or 0.0) for s in spans], dtype=np.float64)
        p95 = float(np.percentile(durations, 95)) if len(durations) > 0 else 0.0

        if err_rate > error_rate_threshold:
            onset_ms = int((err_spans[0] if err_spans else spans[0]).get("start_ts_ms") or 0)
            findings.append(
                AnomalyFindingV1(
                    asset_ref=asset_ref,
                    signal_type="trace",
                    signal_name="trace.red.error_rate",
                    onset_at=_ms_to_iso(onset_ms),
                    score=round(normalize_score(err_rate * 15.0, scale=4.0), 4),
                    deviation=f"err_rate={err_rate:.2%}",
                    observed=round(err_rate, 4),
                    baseline=error_rate_threshold,
                    evidence=EvidenceRef(
                        source="snapshot",
                        query_ref=f"{trace_base}#asset={asset_ref}&metric=error_rate",
                        window_start_ms=int(spans[0].get("start_ts_ms") or 0),
                        window_end_ms=int(spans[-1].get("start_ts_ms") or 0),
                    ),
                )
            )
        if p95 > p95_ms_threshold:
            slow_span = next(
                (s for s in spans if float(s.get("duration_ms") or 0.0) > p95_ms_threshold),
                spans[0],
            )
            findings.append(
                AnomalyFindingV1(
                    asset_ref=asset_ref,
                    signal_type="trace",
                    signal_name="trace.red.latency_p95_ms",
                    onset_at=_ms_to_iso(int(slow_span.get("start_ts_ms") or 0)),
                    score=round(normalize_score(p95 / max(1.0, p95_ms_threshold) * 3.0, scale=6.0), 4),
                    deviation=f"p95={p95:.1f}ms",
                    observed=round(p95, 2),
                    baseline=p95_ms_threshold,
                    evidence=EvidenceRef(
                        source="snapshot",
                        query_ref=f"{trace_base}#asset={asset_ref}&metric=p95_ms",
                        window_start_ms=int(spans[0].get("start_ts_ms") or 0),
                        window_end_ms=int(spans[-1].get("start_ts_ms") or 0),
                    ),
                )
            )

    events_base = events_uri or f"snapshot://{snapshot_id}/change_events_meso.jsonl"
    for ev in change_events:
        ts_ms = int(ev.get("ts_ms") or 0)
        asset_ref = str(ev.get("asset_ref") or "unknown")
        ev_type = str(ev.get("event_type") or "change")
        summary = str(ev.get("summary") or ev_type)
        findings.append(
            AnomalyFindingV1(
                asset_ref=asset_ref,
                signal_type="event",
                signal_name=f"event.{ev_type}",
                onset_at=_ms_to_iso(ts_ms),
                score=0.5,
                deviation=summary,
                evidence=EvidenceRef(
                    source="snapshot",
                    query_ref=f"{events_base}#ts={ts_ms}&asset={asset_ref}",
                    window_start_ms=ts_ms,
                    window_end_ms=ts_ms,
                ),
            )
        )
    return findings
