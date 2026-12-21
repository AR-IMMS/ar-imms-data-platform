"""Block 3: Drain3 60s/5m log burst scorer preserving 1-second onset_at precision."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

from arimms_dp.fusion import normalize_score
from arimms_dp.logs.drain import mine_templates_invariant
from contracts.common import EvidenceRef
from contracts.v1 import AnomalyFindingV1

_ERROR_SEVERITIES = {"ERROR", "FATAL"}


def _ms_to_iso_1s(ts_ms: int) -> str:
    sec = ts_ms // 1000
    return datetime.fromtimestamp(sec, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def score_snapshot_logs(
    log_rows: list[dict[str, Any]],
    *,
    snapshot_id: str,
    artifact_uri: str | None = None,
    t_true_start_ms: int | None = None,
    burst_window_s: int = 60,
    baseline_window_s: int = 300,
    min_error_count: int = 3,
    min_burst_multiplier: float = 2.0,
) -> list[AnomalyFindingV1]:
    """Detect ERROR/FATAL Drain3 template bursts over 60s vs strictly pre-fault baseline.

    Suppresses chronic steady-state background warning/error templates that already
    repeat at a comparable rate strictly before the fault/burst boundary (zero future
    lookahead), preserving deterministic ``sha256[:12]`` template IDs and 1-second
    ``onset_at``.

    Args:
        log_rows: Micro-horizon log rows from ``SnapshotData.logs_micro``.
        snapshot_id: Owning snapshot identifier.
        artifact_uri: URI to the micro logs Parquet artifact for ``EvidenceRef``.
        t_true_start_ms: Optional causal boundary timestamp separating pre-fault baseline
            (``ts_ms < t_true_start_ms``) from the active window (``ts_ms >= t_true_start_ms``).
        burst_window_s: Active burst window width (seconds, default 60s).
        baseline_window_s: Comparison baseline window width (seconds, default 300s).
        min_error_count: Minimum matching error occurrences in burst window.
        min_burst_multiplier: Required ratio of burst count over expected baseline count.

    Returns:
        List of ``AnomalyFindingV1`` entries for genuinely surging log templates.
    """
    if not log_rows:
        return []
    all_ts = [int(r["ts_ms"]) for r in log_rows if r.get("ts_ms") is not None]
    if not all_ts:
        return []
    global_min_ts = min(all_ts)

    error_rows = [
        r for r in log_rows if str(r.get("severity") or "").upper() in _ERROR_SEVERITIES
    ]
    if not error_rows:
        return []

    templates = mine_templates_invariant([str(r.get("body") or "") for r in error_rows])
    grouped: dict[tuple[str, str], list[tuple[int, str]]] = defaultdict(list)
    for row, tmpl in zip(error_rows, templates):
        grouped[(str(row.get("asset_ref") or "unknown"), tmpl.template_id)].append(
            (int(row["ts_ms"]), tmpl.pattern)
        )

    burst_ms = max(1, burst_window_s) * 1000
    base_ms = max(burst_ms, baseline_window_s * 1000)
    ref_base = artifact_uri or f"snapshot://{snapshot_id}/logs_micro.parquet"
    findings: list[AnomalyFindingV1] = []

    for (asset_ref, template_id), entries in sorted(grouped.items()):
        entries.sort(key=lambda pair: pair[0])
        ts_list = [ts for ts, _ in entries]

        use_causal_boundary = False
        scan_entries = entries
        base_rate_per_burst = 0.0
        if t_true_start_ms is not None and (t_true_start_ms - global_min_ts) >= burst_ms:
            active_entries = [(ts, pat) for ts, pat in entries if ts >= t_true_start_ms]
            if len(active_entries) >= min_error_count:
                # Active fault at/after t_true_start_ms: compare against strictly pre-fault rate.
                use_causal_boundary = True
                scan_entries = active_entries
                win_lo = max(global_min_ts, t_true_start_ms - base_ms)
                eff_pre_ms = min(base_ms, t_true_start_ms - global_min_ts)
                pre_hits = sum(1 for ts in ts_list if win_lo <= ts < t_true_start_ms)
                base_rate_per_burst = pre_hits * (burst_ms / max(1, eff_pre_ms))
            # Else: fall back to scanning early-onset entries (< t_true_start_ms) using
            # strictly pre-burst baseline below (zero future lookahead).

        scan_ts = [ts for ts, _ in scan_entries]
        # O(n) sliding window to locate the earliest peak burst window.
        best_left = 0
        best_right = 0
        best_count = 0
        left = 0
        for right, ts_r in enumerate(scan_ts):
            while ts_r - scan_ts[left] >= burst_ms:
                left += 1
            count = right - left + 1
            if count > best_count:
                best_count = count
                best_left = left
                best_right = right

        if best_count < min_error_count:
            continue

        burst_start = scan_ts[best_left]
        burst_end = scan_ts[best_right]

        if not use_causal_boundary:
            # Strictly pre-burst baseline only (never look ahead after burst_end).
            pre_span_ms = burst_start - global_min_ts
            if pre_span_ms >= burst_ms:
                win_lo = max(global_min_ts, burst_start - base_ms)
                pre_hits = sum(1 for ts in ts_list if win_lo <= ts < burst_start)
                eff_pre_ms = min(base_ms, pre_span_ms)
                base_rate_per_burst = pre_hits * (burst_ms / max(1, eff_pre_ms))
            else:
                base_rate_per_burst = 0.0

        # Suppress chronic steady-state background warning/error templates.
        if base_rate_per_burst > 0.0 and best_count < (min_burst_multiplier * base_rate_per_burst):
            continue

        raw_ratio = (best_count - base_rate_per_burst) / max(1.0, base_rate_per_burst)
        onset_ms = burst_start
        pattern = scan_entries[best_left][1]

        findings.append(
            AnomalyFindingV1(
                asset_ref=asset_ref,
                signal_type="log",
                signal_name=f"drain:{template_id}",
                onset_at=_ms_to_iso_1s(onset_ms),
                score=round(normalize_score(max(1.0, raw_ratio), scale=4.0), 4),
                # Leave causal_z=None so PageRank weights logs via normalized score
                # (avoiding log burst ratios dominating metric Z-scores).
                causal_z=None,
                deviation=f"burst={best_count}/{burst_window_s}s base={base_rate_per_burst:.1f} pattern={pattern[:80]}",
                observed=float(best_count),
                baseline=round(base_rate_per_burst, 2),
                evidence=EvidenceRef(
                    source="snapshot",
                    query_ref=f"{ref_base}#asset={asset_ref}&template={template_id}",
                    window_start_ms=burst_start,
                    window_end_ms=burst_end,
                ),
            )
        )
    return findings
