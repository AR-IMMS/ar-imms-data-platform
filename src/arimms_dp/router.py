"""Block 1: Data Router & Asset-Aware Freshness assessment."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from contracts.v1 import AssetGraphNodeV1


@dataclass(frozen=True)
class AssetSignalProfile:
    """Declares which telemetry modalities an asset kind actually emits."""

    asset_kind: str
    has_metrics: bool = True
    has_logs: bool = True
    has_traces: bool = False


@dataclass(frozen=True)
class SignalFreshness:
    """Freshness status per signal modality."""

    status: Literal["ok", "missing_data", "not_applicable"]
    lag_seconds: float | None = None


def infer_signal_profile(node: AssetGraphNodeV1) -> AssetSignalProfile:
    """Infer expected telemetry modalities from an AssetGraphNodeV1.

    Physical ancestors without ``node_id`` (e.g., ``site``, ``room``, ``rack``,
    or uninstrumented ``COOLING``) yield all-false profiles so missing signals
    are reported as ``not_applicable`` instead of false ``missing_data``.
    """
    has_node_id = bool(node.labels.get("node_id") or node.labels.get("ar_imms.node_id"))
    if node.kind == "workload":
        return AssetSignalProfile(
            asset_kind="workload",
            has_metrics=True,
            has_logs=True,
            has_traces=True,
        )
    if node.kind == "asset" and (has_node_id or (node.asset_type or "").upper() in {"SERVER", "NODE"}):
        return AssetSignalProfile(
            asset_kind=(node.asset_type or "asset").lower(),
            has_metrics=True,
            has_logs=True,
            has_traces=False,
        )
    return AssetSignalProfile(
        asset_kind=node.kind,
        has_metrics=False,
        has_logs=False,
        has_traces=False,
    )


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
