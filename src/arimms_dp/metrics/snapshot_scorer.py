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
    "version": "v1.6",
    "baseline": "macro_t_minus_24h_median_mad_iqr_std_p99_p01",
    "fallback_baseline": "meso_first_25pct",
    "z_threshold": 3.5,
    "min_consecutive_breaches": 2,
    "tail_aware_min_samples": 30,
    "tail_quantile_divisor": 2.326,
    "ewma_alpha": 0.3,
    "ewma_window_steps": 4,
    "ewma_drift_z_threshold": 2.5,
    "ewma_slope_scale_factor": 0.35,
    "log_burst_window_s": 60,
    "log_baseline_window_s": 300,
    "log_min_error_count": 3,
    "log_baseline_burst_multiplier": 2.0,
    "trace_error_rate_threshold": 0.05,
    "trace_p95_ms_threshold": 500.0,
    "trace_self_time_z_threshold": 3.5,
    "trace_min_pre_spans": 5,
    "trace_min_active_spans": 5,
    "pagerank_damping": 0.60,
    "pagerank_onset_decay_s": 60.0,
    "pagerank_shared_ancestor_up_scale": 2.5,
    "transforms": [
        {
            "op": "robust_zscore",
            "dispersion_estimators": ["mad", "iqr", "winsorized_0.75_std_p01_p99", "asymmetric_p99_p01_onesided"],
            "scale_floor": 1e-3,
        },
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
    min_consecutive_breaches: int = 2,
) -> tuple[list[AnomalyFindingV1], list[str]]:
    """Detect metric deviations against the T-24h macro baseline.

    Uses a multi-estimator dispersion floor (``max(1.4826 * MAD, IQR / 1.349, 0.75 * std, 1e-3)``)
    so quantized/piecewise-flat baselines with ``MAD == 0`` do not explode Z-scores, and
    requires ``min_consecutive_breaches`` consecutive breaching samples to suppress
    isolated single-point noise.

    Falls back to the earliest 25% of ``meso_rows`` when ``macro_rows`` lacks a
    matching series, recording a note so callers know baseline contamination is possible.

    Args:
        meso_rows: Meso-horizon metric rows from ``SnapshotData.metrics_meso``.
        macro_rows: Macro ``T - 24h`` baseline rows from ``SnapshotData.metrics_macro_baseline``.
        snapshot_id: Owning snapshot identifier.
        artifact_uri: URI to the meso metrics Parquet artifact for ``EvidenceRef``.
        z_threshold: Minimum robust Z-score to emit an anomaly finding.
        min_consecutive_breaches: Consecutive breaching samples required (clamped to 1 for 1-point series).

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
        sigma_mad = 1.4826 * mad
        q75, q25 = np.percentile(arr, [75, 25])
        sigma_iqr = float(q75 - q25) / 1.349
        # Robust asymmetric quantile floor (p99/p01 over one-sided 99th-percentile divisor 2.326)
        # and winsorized std (clipped to [p01, p99]) so a single extreme baseline spike cannot
        # explode sigma_std or mute alerts for 24h.
        if arr.size >= 30:
            p01, p99 = np.percentile(arr, [1, 99])
            sigma_std = float(np.std(np.clip(arr, p01, p99)))
            tail_hi = max(0.0, float(p99) - median) / 2.326
            tail_lo = max(0.0, median - float(p01)) / 2.326
        else:
            sigma_std = float(np.std(arr))
            tail_hi = 0.0
            tail_lo = 0.0
        # Multi-estimator floor prevents scale collapse when MAD == 0 on piecewise-flat metrics.
        scale = max(sigma_mad, sigma_iqr, 0.75 * sigma_std, 1e-3)

        arr_meso = np.asarray([v for _, v in series], dtype=np.float64)
        slopes = causal_ewma_slope(arr_meso, alpha=0.3, window_steps=4)
        finite_slopes = slopes[np.isfinite(slopes)]
        peak_slope = float(np.max(np.abs(finite_slopes))) if finite_slopes.size > 0 else 0.0

        req_consecutive = 1 if len(series) <= 1 else max(1, int(min_consecutive_breaches))
        first_breach_ts: int | None = None
        peak_z = 0.0
        peak_val = median
        breach_reason = "z"
        run_len = 0
        run_start_ts: int | None = None
        run_start_reason = "z"
        run_peak_z = 0.0
        run_peak_val = median
        for idx, (ts_ms, val) in enumerate(series):
            eff_scale = max(scale, tail_hi if val >= median else tail_lo)
            z = abs(val - median) / eff_scale
            slope_val = slopes[idx]
            is_drift = (
                math.isfinite(float(slope_val))
                and abs(float(slope_val)) >= (0.35 * eff_scale)
                and z >= 2.5
            )
            if z >= z_threshold or is_drift:
                reason = "z" if z >= z_threshold else "ewma_slope"
                if run_len == 0:
                    run_start_ts = ts_ms
                    run_start_reason = reason
                    run_peak_z = z
                    run_peak_val = val
                elif z > run_peak_z:
                    run_peak_z = z
                    run_peak_val = val
                run_len += 1
                if run_len >= req_consecutive:
                    if first_breach_ts is None:
                        first_breach_ts = run_start_ts
                        breach_reason = run_start_reason
                    if run_peak_z > peak_z:
                        peak_z = run_peak_z
                        peak_val = run_peak_val
            else:
                run_len = 0
                run_start_ts = None
                run_peak_z = 0.0
                run_peak_val = median

        if first_breach_ts is None:
            continue

        findings.append(
            AnomalyFindingV1(
                asset_ref=asset_ref,
                signal_type="metric",
                signal_name=metric_name,
                onset_at=_ms_to_iso(first_breach_ts),
                score=round(normalize_score(peak_z, scale=6.0), 4),
                causal_z=round(peak_z, 4),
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
