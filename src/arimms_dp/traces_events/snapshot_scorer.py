"""Block 4: Optional trace RED and deploy/change event scoring over IncidentSnapshotV1."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import math
from typing import Any

import numpy as np

from arimms_dp.fusion import normalize_score
from contracts.common import EvidenceRef
from contracts.v1 import AnomalyFindingV1


def _ms_to_iso(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _compute_self_durations_ms(trace_rows: list[dict[str, Any]]) -> list[float]:
    """Compute span self-time (inclusive duration minus direct children) per trace."""
    child_sum_by_parent: dict[tuple[str, str], float] = defaultdict(float)
    for row in trace_rows:
        tid = str(row.get("trace_id") or "").strip()
        pid = str(row.get("parent_span_id") or "").strip()
        if tid and pid:
            child_sum_by_parent[(tid, pid)] += max(0.0, float(row.get("duration_ms") or 0.0))

    out: list[float] = []
    for row in trace_rows:
        raw_self = row.get("self_duration_ms")
        if raw_self is not None:
            try:
                val = float(raw_self)
                if math.isfinite(val) and val >= 0.0:
                    out.append(val)
                    continue
            except (TypeError, ValueError):
                pass
        dur = max(0.0, float(row.get("duration_ms") or 0.0))
        tid = str(row.get("trace_id") or "").strip()
        sid = str(row.get("span_id") or "").strip()
        child_sum = child_sum_by_parent.get((tid, sid), 0.0) if (tid and sid) else 0.0
        out.append(max(0.0, dur - child_sum))
    return out


def _is_error_span(span: dict[str, Any]) -> bool:
    code = str(span.get("status_code") or "").upper()
    return code == "STATUS_CODE_ERROR" or int(span.get("http_status") or 0) >= 500


def score_snapshot_traces_and_events(
    trace_rows: list[dict[str, Any]],
    change_events: list[dict[str, Any]],
    *,
    snapshot_id: str,
    traces_uri: str | None = None,
    events_uri: str | None = None,
    error_rate_threshold: float = 0.05,
    p95_ms_threshold: float = 500.0,
    self_time_z_threshold: float = 3.5,
) -> list[AnomalyFindingV1]:
    """Emit trace self-time/RED anomalies (when traces exist) and contextual change events."""
    findings: list[AnomalyFindingV1] = []
    self_durations = _compute_self_durations_ms(trace_rows)
    by_asset: dict[str, list[tuple[dict[str, Any], float]]] = defaultdict(list)
    all_ts: list[int] = []
    for row, self_ms in zip(trace_rows, self_durations):
        ts = int(row.get("start_ts_ms") or 0)
        if ts > 0:
            all_ts.append(ts)
        by_asset[str(row.get("asset_ref") or "unknown")].append((row, self_ms))

    global_min_ts = min(all_ts) if all_ts else 0
    global_max_ts = max(all_ts) if all_ts else 0
    has_pre_fault_window = (global_max_ts - global_min_ts) >= 120_000
    split_ts = global_min_ts + int(0.45 * (global_max_ts - global_min_ts))

    trace_base = traces_uri or f"snapshot://{snapshot_id}/traces_micro.parquet"
    for asset_ref, paired in sorted(by_asset.items()):
        paired.sort(key=lambda item: int(item[0].get("start_ts_ms") or 0))
        spans = [s for s, _ in paired]
        win_start = int(spans[0].get("start_ts_ms") or 0)
        win_end = int(spans[-1].get("start_ts_ms") or 0)

        if has_pre_fault_window:
            pre = [(s, sd) for s, sd in paired if int(s.get("start_ts_ms") or 0) < split_ts]
            active = [(s, sd) for s, sd in paired if int(s.get("start_ts_ms") or 0) >= split_ts]
            if len(pre) >= 5 and len(active) >= 5:
                pre_err_rate = sum(1 for s, _ in pre if _is_error_span(s)) / len(pre)
                active_errs = [s for s, _ in active if _is_error_span(s)]
                active_err_rate = len(active_errs) / len(active)
                if len(active_errs) >= 2 and active_err_rate > max(error_rate_threshold, 2.0 * pre_err_rate):
                    onset_ms = int(active_errs[0].get("start_ts_ms") or win_start)
                    err_z = (active_err_rate - pre_err_rate) / max(0.01, pre_err_rate)
                    findings.append(
                        AnomalyFindingV1(
                            asset_ref=asset_ref,
                            signal_type="trace",
                            signal_name="trace.red.error_rate",
                            onset_at=_ms_to_iso(onset_ms),
                            score=round(normalize_score(active_err_rate * 15.0, scale=4.0), 4),
                            deviation=f"z={min(200.0, err_z):.2f},err_rate={active_err_rate:.2%},base_err={pre_err_rate:.2%}",
                            observed=round(active_err_rate, 4),
                            baseline=round(pre_err_rate, 4),
                            evidence=EvidenceRef(
                                source="snapshot",
                                query_ref=f"{trace_base}#asset={asset_ref}&metric=error_rate",
                                window_start_ms=win_start,
                                window_end_ms=win_end,
                            ),
                        )
                    )

                pre_arr = np.asarray([sd for _, sd in pre], dtype=np.float64)
                act_arr = np.asarray([sd for _, sd in active], dtype=np.float64)
                med = float(np.median(pre_arr))
                mad = float(np.median(np.abs(pre_arr - med)))
                q75, q25 = np.percentile(pre_arr, [75, 25])
                scale = max(1.4826 * mad, float(q75 - q25) / 1.349, 0.75 * float(np.std(pre_arr)), 1.0)
                base_p95 = float(np.percentile(pre_arr, 95))
                active_p95 = float(np.percentile(act_arr, 95))
                z = (active_p95 - med) / scale
                if z >= self_time_z_threshold and active_p95 >= max(30.0, 2.0 * base_p95):
                    breach_thresh = max(med + self_time_z_threshold * scale, 2.0 * base_p95)
                    slow_span = next(
                        (s for s, sd in active if sd >= breach_thresh),
                        active[0][0],
                    )
                    findings.append(
                        AnomalyFindingV1(
                            asset_ref=asset_ref,
                            signal_type="trace",
                            signal_name="trace.red.self_latency_ms",
                            onset_at=_ms_to_iso(int(slow_span.get("start_ts_ms") or win_start)),
                            score=round(normalize_score(z, scale=6.0), 4),
                            deviation=f"z={z:.2f},self_p95={active_p95:.1f}ms,base_p95={base_p95:.1f}ms",
                            observed=round(active_p95, 2),
                            baseline=round(base_p95, 2),
                            evidence=EvidenceRef(
                                source="snapshot",
                                query_ref=f"{trace_base}#asset={asset_ref}&metric=self_p95_ms",
                                window_start_ms=win_start,
                                window_end_ms=win_end,
                            ),
                        )
                    )
                continue

        # Short-window fallback (no pre-fault span history): static RED thresholds.
        err_spans = [s for s in spans if _is_error_span(s)]
        err_rate = len(err_spans) / max(1, len(spans))
        durations = np.asarray([sd for _, sd in paired], dtype=np.float64)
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
                        window_start_ms=win_start,
                        window_end_ms=win_end,
                    ),
                )
            )
        if p95 > p95_ms_threshold:
            slow_span = next(
                (s for s, sd in paired if sd > p95_ms_threshold),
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
                        window_start_ms=win_start,
                        window_end_ms=win_end,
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
