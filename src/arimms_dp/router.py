from __future__ import annotations

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class AssetSignalProfile:
    """Declares which telemetry modalities an asset kind actually emits."""

    asset_kind: str
    has_metrics: bool = True
    has_logs: bool = True
    has_traces: bool = False


@dataclass(frozen=True)
class SignalFreshness:
    """Freshness status per signal modality (Block 1: Data Router & Asset-Aware Freshness)."""

    status: Literal["ok", "missing_data", "not_applicable"]
    lag_seconds: float | None = None


def assess_freshness(
    profile: AssetSignalProfile,
    *,
    metrics_lag_s: float | None,
    logs_lag_s: float | None,
    traces_lag_s: float | None,
    max_lag_s: float = 120.0,
) -> dict[str, SignalFreshness]:
    """Evaluate freshness per modality; infra assets without Traces yield not_applicable."""

    def _check(expected: bool, lag: float | None) -> SignalFreshness:
        if not expected:
            return SignalFreshness(status="not_applicable", lag_seconds=None)
        if lag is None or lag > max_lag_s:
            return SignalFreshness(status="missing_data", lag_seconds=lag)
        return SignalFreshness(status="ok", lag_seconds=lag)

    return {
        "metrics": _check(profile.has_metrics, metrics_lag_s),
        "logs": _check(profile.has_logs, logs_lag_s),
        "traces": _check(profile.has_traces, traces_lag_s),
    }
