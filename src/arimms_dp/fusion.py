from __future__ import annotations

import math
from typing import Iterable

from contracts.v1 import AnomalyFindingV1 as AnomalyFinding


def normalize_score(raw_value: float, scale: float = 6.0) -> float:
    """Map heterogeneous detector scores (e.g. Robust Z-score, IForest) into [0.0, 1.0]."""
    if not math.isfinite(raw_value) or raw_value <= 0.0:
        return 0.0
    if scale <= 0.0:
        scale = 1.0
    return min(1.0, max(0.0, 1.0 - math.exp(-raw_value / scale)))


def apply_maintenance_filter(
    findings: Iterable[AnomalyFinding],
    maintenance_windows: list[dict[str, str]],
) -> list[AnomalyFinding]:
    """Tag findings occurring inside active maintenance windows as suppressed='maintenance'."""
    active_assets = {str(w.get("asset_ref", "")) for w in maintenance_windows if w.get("asset_ref")}
    out: list[AnomalyFinding] = []
    for f in findings:
        if f.asset_ref in active_assets and f.suppressed is None:
            out.append(f.model_copy(update={"suppressed": "maintenance"}))
        else:
            out.append(f)
    return out


def fuse_chronological_findings(
    findings: Iterable[AnomalyFinding],
    maintenance_windows: list[dict[str, str]] | None = None,
) -> list[AnomalyFinding]:
    """Block 5: Merge Metrics/Logs/Traces/Events chronologically by onset_at and apply maintenance filter."""
    filtered = apply_maintenance_filter(findings, maintenance_windows or [])
    return sorted(filtered, key=lambda f: (f.onset_at, -f.score))
