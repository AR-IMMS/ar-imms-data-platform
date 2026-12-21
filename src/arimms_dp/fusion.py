"""Block 5: Chronological Fusion, score normalization, and time-window maintenance filter."""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any, Iterable

from contracts.v1 import AnomalyFindingV1 as AnomalyFinding


def normalize_score(raw_value: float, scale: float = 6.0) -> float:
    """Map heterogeneous detector scores (e.g., Robust Z-score, IForest) into [0.0, 1.0]."""
    if not math.isfinite(raw_value) or raw_value <= 0.0:
        return 0.0
    if scale <= 0.0:
        scale = 1.0
    return min(1.0, max(0.0, 1.0 - math.exp(-raw_value / scale)))


def _parse_iso_ms(raw: Any) -> int | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def _in_maintenance_window(onset_ms: int | None, window: dict[str, Any]) -> bool:
    start_ms = _parse_iso_ms(window.get("start_at") or window.get("start"))
    end_ms = _parse_iso_ms(window.get("end_at") or window.get("end"))
    # If timestamps are omitted on legacy callers, match by asset_ref alone.
    if start_ms is None and end_ms is None:
        return True
    if onset_ms is None:
        return False
    if start_ms is not None and onset_ms < start_ms:
        return False
    if end_ms is not None and onset_ms > end_ms:
        return False
    return True


def apply_maintenance_filter(
    findings: Iterable[AnomalyFinding],
    maintenance_windows: list[dict[str, Any]],
) -> list[AnomalyFinding]:
    """Tag findings occurring inside active maintenance ``[start_at, end_at]`` windows."""
    by_asset: dict[str, list[dict[str, Any]]] = {}
    for w in maintenance_windows:
        ref = str(w.get("asset_ref") or "").strip()
        if ref:
            by_asset.setdefault(ref, []).append(w)

    out: list[AnomalyFinding] = []
    for f in findings:
        windows = by_asset.get(f.asset_ref)
        if windows and f.suppressed is None:
            onset_ms = _parse_iso_ms(f.onset_at)
            if any(_in_maintenance_window(onset_ms, w) for w in windows):
                out.append(f.model_copy(update={"suppressed": "maintenance"}))
                continue
        out.append(f)
    return out


def fuse_chronological_findings(
    findings: Iterable[AnomalyFinding],
    maintenance_windows: list[dict[str, Any]] | None = None,
) -> list[AnomalyFinding]:
    """Merge Metrics/Logs/Traces/Events chronologically by onset_at and apply maintenance filter."""
    filtered = apply_maintenance_filter(findings, maintenance_windows or [])
    return sorted(filtered, key=lambda f: (f.onset_at, -f.score))
