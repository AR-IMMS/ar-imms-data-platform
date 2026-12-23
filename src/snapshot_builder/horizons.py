"""Fixed multi-horizon lookback window computation for IncidentSnapshotV1."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from contracts.v1 import HorizonWindowV1, RequestedHorizon, SnapshotHorizonsV1

_EXPANDED_SECONDS: dict[RequestedHorizon, int] = {
    "6h": 6 * 3600,
    "24h": 24 * 3600,
}


def parse_iso_to_ms(raw: str | None) -> int | None:
    """Parse an ISO-8601 timestamp string into UTC epoch milliseconds.

    Args:
        raw: Timestamp string (e.g., ``'2026-12-20T10:00:00Z'``).

    Returns:
        UTC epoch milliseconds, or ``None`` if input is missing or unparseable.
    """
    if not raw or not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def compute_t_true_start_ms(
    alerts: list[dict[str, Any]],
    triggered_at: str | None = None,
    *,
    buffer_seconds: int = 120,
    now_ms: int | None = None,
) -> int:
    """Compute ``t_true_start`` as earliest alert ``startsAt`` minus fixed buffer.

    Args:
        alerts: Alert records carrying ``starts_at`` or ``startsAt``.
        triggered_at: Optional fallback incident trigger timestamp (ISO-8601).
        buffer_seconds: Fixed pre-alert buffer compensating rule pending duration (seconds).
        now_ms: Optional fallback clock value in UTC epoch milliseconds.

    Returns:
        Anchor timestamp ``t_true_start_ms`` (UTC epoch ms, non-negative).
    """
    candidates: list[int] = []
    for alert in alerts:
        ts = parse_iso_to_ms(alert.get("starts_at") or alert.get("startsAt"))
        if ts is not None and ts > 0:
            candidates.append(ts)
    if candidates:
        anchor_ms = min(candidates)
    else:
        trig_ms = parse_iso_to_ms(triggered_at)
        if trig_ms is not None and trig_ms > 0:
            anchor_ms = trig_ms
        elif now_ms is not None:
            anchor_ms = now_ms
        else:
            anchor_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    return max(0, anchor_ms - max(0, buffer_seconds) * 1000)


def compute_fixed_horizons(
    t_true_start_ms: int,
    *,
    micro_half_window_s: int = 300,
    meso_lookback_s: int = 3600,
    macro_offset_s: int = 86_400,
    step_s: int = 15,
) -> SnapshotHorizonsV1:
    """Build the 3 fixed lookback horizons without change-point detection.

    Args:
        t_true_start_ms: Anchor timestamp in UTC epoch milliseconds.
        micro_half_window_s: Half-width of the micro log/trace window (seconds, default 300s = ±5m).
        meso_lookback_s: Length of the meso metrics/events lookback (seconds, default 3600s = 60m).
        macro_offset_s: Offset for same-time-of-day baseline slice (seconds, default 86400s = 24h).
        step_s: Sampling step for range metric queries (seconds).

    Returns:
        ``SnapshotHorizonsV1`` with ``micro``, ``meso``, and ``macro`` bounds.
    """
    micro_half_ms = max(1, micro_half_window_s) * 1000
    meso_ms = max(step_s, meso_lookback_s) * 1000
    macro_offset_ms = max(meso_ms, macro_offset_s * 1000)

    meso_start = max(0, t_true_start_ms - meso_ms)
    meso_end = max(meso_start + step_s * 1000, t_true_start_ms)

    macro_start = max(0, meso_start - macro_offset_ms)
    macro_end = max(macro_start + step_s * 1000, meso_end - macro_offset_ms)

    return SnapshotHorizonsV1(
        micro=HorizonWindowV1(
            start_ms=max(0, t_true_start_ms - micro_half_ms),
            end_ms=t_true_start_ms + micro_half_ms,
        ),
        meso=HorizonWindowV1(start_ms=meso_start, end_ms=meso_end, step_s=step_s),
        macro=HorizonWindowV1(start_ms=macro_start, end_ms=macro_end, step_s=step_s),
    )


def compute_expanded_horizon(
    t_true_start_ms: int,
    requested_horizon: RequestedHorizon,
    *,
    step_s: int = 60,
) -> HorizonWindowV1:
    """Compute a fixed Round-2 expanded lookback horizon (``6h`` or ``24h``).

    Args:
        t_true_start_ms: Anchor timestamp from the Round-1 snapshot (UTC epoch ms).
        requested_horizon: Fixed horizon whitelist (``'6h'`` or ``'24h'``).
        step_s: Coarser sampling step (seconds) to keep expanded payloads compact.

    Returns:
        ``HorizonWindowV1`` covering ``[t_true_start - horizon, t_true_start]``.
    """
    width_ms = _EXPANDED_SECONDS[requested_horizon] * 1000
    start_ms = max(0, t_true_start_ms - width_ms)
    end_ms = max(start_ms + step_s * 1000, t_true_start_ms)
    return HorizonWindowV1(start_ms=start_ms, end_ms=end_ms, step_s=step_s)
