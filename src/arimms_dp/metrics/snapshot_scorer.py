"""Block 2: Robust Z-score scorer over IncidentSnapshotV1 metrics using T-24h macro baseline."""

from __future__ import annotations

import math
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

import numpy as np

from arimms_dp.fusion import normalize_score
from contracts.common import EvidenceRef
from contracts.v1 import AnomalyFindingV1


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

        first_breach_ts: int | None = None
        peak_z = 0.0
        peak_val = median
        for ts_ms, val in series:
            z = abs(val - median) / scale
            if z >= z_threshold:
                if first_breach_ts is None:
                    first_breach_ts = ts_ms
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
                deviation=f"z={peak_z:.2f}",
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
