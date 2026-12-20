"""Block 2: Robust Z-score scorer over IncidentSnapshotV1 metrics using T-24h macro baseline."""

from __future__ import annotations

import hashlib
import json
import math
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

import numpy as np

from arimms_dp.fusion import normalize_score
from arimms_dp.metrics.features.transforms import causal_ewma_slope
from contracts.common import EvidenceRef
from contracts.v1 import AnomalyFindingV1

SNAPSHOT_FEATURE_SPEC: dict[str, Any] = {
    "version": "v1.1",
    "baseline": "macro_t_minus_24h_median_mad",
    "fallback_baseline": "meso_first_25pct",
    "z_threshold": 3.5,
    "transforms": [
        {"op": "robust_zscore", "scale_floor": 1e-3},
        {"op": "causal_ewma_slope", "alpha": 0.3, "window_steps": 4, "drift_z_threshold": 2.5},
    ],
}


def compute_feature_set_hash(spec: dict[str, Any] | None = None) -> str:
    """Return a deterministic SHA-256 hash identifying the active feature spec."""
    payload = json.dumps(spec or SNAPSHOT_FEATURE_SPEC, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def _ms_to_iso(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def score_snapshot_metrics(
    meso_rows: list[dict[str, Any]],
    macro_rows: list[dict[str, Any]],
    *,
    snapshot_id: str,
    artifact_uri: str | None = None,
    z_threshold: float = 3.5,
) -> tuple[list[AnomalyFindingV1], list[str]]:
    """Detect metric deviations against the T-24h macro baseline.

    Falls back to the earliest 25% of ``meso_rows`` when ``macro_rows`` lacks a
    matching series, recording a note so callers know baseline contamination is possible.

    Args:
        meso_rows: Meso-horizon metric rows from ``SnapshotData.metrics_meso``.
        macro_rows: Macro ``T - 24h`` baseline rows from ``SnapshotData.metrics_macro_baseline``.
        snapshot_id: Owning snapshot identifier.
        artifact_uri: URI to the meso metrics Parquet artifact for ``EvidenceRef``.
        z_threshold: Minimum robust Z-score to emit an anomaly finding.

    Returns:
        Tuple of ``(findings, notes)``.
    """
    notes: list[str] = []
    macro_by_key: dict[tuple[str, str], list[float]] = defaultdict(list)
    for row in macro_rows:
        val = row.get("value")
        if val is not None and math.isfinite(float(val)):
            macro_by_key[(str(row["asset_ref"]), str(row["metric_name"]))].append(float(val))

    meso_by_key: dict[tuple[str, str], list[tuple[int, float]]] = defaultdict(list)
    for row in meso_rows:
        val = row.get("value")
        if val is not None and math.isfinite(float(val)):
            meso_by_key[(str(row["asset_ref"]), str(row["metric_name"]))].append(
                (int(row["ts_ms"]), float(val))
            )

    findings: list[AnomalyFindingV1] = []
    used_fallback = False
    ref_base = artifact_uri or f"snapshot://{snapshot_id}/metrics_meso.parquet"

    for (asset_ref, metric_name), series in sorted(meso_by_key.items()):
        series.sort(key=lambda pair: pair[0])
        baseline_vals = macro_by_key.get((asset_ref, metric_name))
        if not baseline_vals:
            used_fallback = True
            cut = max(1, len(series) // 4)
            baseline_vals = [v for _, v in series[:cut]]

        arr = np.asarray(baseline_vals, dtype=np.float64)
        median = float(np.median(arr))
        mad = float(np.median(np.abs(arr - median)))
        # Floor avoids dividing by zero on nearly flat healthy metrics.
        scale = max(1.4826 * mad, 1e-3)

        arr_meso = np.asarray([v for _, v in series], dtype=np.float64)
        slopes = causal_ewma_slope(arr_meso, alpha=0.3, window_steps=4)
        finite_slopes = slopes[np.isfinite(slopes)]
        peak_slope = float(np.max(np.abs(finite_slopes))) if finite_slopes.size > 0 else 0.0

        first_breach_ts: int | None = None
        peak_z = 0.0
        peak_val = median
        breach_reason = "z"
        for idx, (ts_ms, val) in enumerate(series):
            z = abs(val - median) / scale
            slope_val = slopes[idx]
            is_drift = (
                math.isfinite(float(slope_val))
                and abs(float(slope_val)) >= (0.35 * scale)
                and z >= 2.5
            )
            if z >= z_threshold or is_drift:
                if first_breach_ts is None:
                    first_breach_ts = ts_ms
                    breach_reason = "z" if z >= z_threshold else "ewma_slope"
                if z > peak_z:
                    peak_z = z
                    peak_val = val

        if first_breach_ts is None:
            continue

        findings.append(
            AnomalyFindingV1(
                asset_ref=asset_ref,
                signal_type="metric",
                signal_name=metric_name,
                onset_at=_ms_to_iso(first_breach_ts),
                score=round(normalize_score(peak_z, scale=6.0), 4),
                deviation=f"z={peak_z:.2f},slope={peak_slope:.3f} ({breach_reason})",
                observed=round(peak_val, 4),
                baseline=round(median, 4),
                evidence=EvidenceRef(
                    source="snapshot",
                    query_ref=f"{ref_base}#asset={asset_ref}&metric={metric_name}",
                    window_start_ms=series[0][0],
                    window_end_ms=series[-1][0],
                ),
            )
        )

    if used_fallback:
        notes.append("macro_baseline_fallback")
    return findings, notes
