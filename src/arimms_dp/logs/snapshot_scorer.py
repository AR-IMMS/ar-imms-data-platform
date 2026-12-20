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
    burst_window_s: int = 60,
    baseline_window_s: int = 300,
    min_error_count: int = 3,
) -> list[AnomalyFindingV1]:
    """Detect ERROR/FATAL Drain3 template bursts over 60s vs 5m windows.

    Preserves deterministic ``sha256[:12]`` template IDs and 1-second ``onset_at``.

    Args:
        log_rows: Micro-horizon log rows from ``SnapshotData.logs_micro``.
        snapshot_id: Owning snapshot identifier.
        artifact_uri: URI to the micro logs Parquet artifact for ``EvidenceRef``.
        burst_window_s: Active burst window width (seconds, default 60s).
        baseline_window_s: Comparison baseline window width (seconds, default 300s).
        min_error_count: Minimum matching error occurrences in burst window.

    Returns:
        List of ``AnomalyFindingV1`` entries for bursting log templates.
    """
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
        end_ts = entries[-1][0]
        burst_start = end_ts - burst_ms
        base_start = end_ts - base_ms

        burst_hits = [ts for ts, _ in entries if ts >= burst_start]
        if len(burst_hits) < min_error_count:
            continue

        base_hits = [ts for ts, _ in entries if base_start <= ts < burst_start]
        base_rate_per_burst = (
            len(base_hits) * (burst_ms / max(1, base_ms - burst_ms))
            if base_ms > burst_ms
            else 0.0
        )
        raw_ratio = (len(burst_hits) - base_rate_per_burst) / max(1.0, base_rate_per_burst)
        onset_ms = burst_hits[0]
        pattern = entries[0][1]

        findings.append(
            AnomalyFindingV1(
                asset_ref=asset_ref,
                signal_type="log",
                signal_name=f"drain:{template_id}",
                onset_at=_ms_to_iso_1s(onset_ms),
                score=round(normalize_score(max(1.0, raw_ratio), scale=4.0), 4),
                deviation=f"burst={len(burst_hits)}/{burst_window_s}s pattern={pattern[:80]}",
                observed=float(len(burst_hits)),
                baseline=round(base_rate_per_burst, 2),
                evidence=EvidenceRef(
                    source="snapshot",
                    query_ref=f"{ref_base}#asset={asset_ref}&template={template_id}",
                    window_start_ms=burst_start,
                    window_end_ms=end_ts,
                ),
            )
        )
    return findings
