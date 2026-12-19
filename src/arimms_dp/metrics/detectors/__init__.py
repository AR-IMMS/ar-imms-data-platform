"""Pluggable Anomaly Detection baselines."""

from arimms_dp.metrics.detectors import iforest as _iforest  # noqa: F401
from arimms_dp.metrics.detectors import zscore as _zscore  # noqa: F401
from arimms_dp.metrics.detectors.registry import create_detector, list_detectors, register_detector

__all__ = ["create_detector", "list_detectors", "register_detector"]
