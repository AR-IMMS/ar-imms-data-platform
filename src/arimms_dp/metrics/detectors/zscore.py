from __future__ import annotations

import numpy as np

from arimms_dp.metrics.detectors.base import BaseDetector
from arimms_dp.metrics.detectors.registry import register_detector

_MASK_SUFFIXES = ("__is_gap", "__is_unsupported", "__is_filled")


class RobustZScoreDetector(BaseDetector):
    name = "robust_zscore"

    def __init__(self) -> None:
        self._medians: np.ndarray = np.empty(0)
        self._scales: np.ndarray = np.empty(0)
        self._active_mask: np.ndarray = np.empty(0, dtype=bool)
        self._threshold: float = 3.5

    def fit(self, X_healthy: np.ndarray, feature_cols: list[str], seed: int = 42) -> None:
        _ = seed
        if X_healthy.shape[0] == 0:
            raise ValueError("RobustZScoreDetector requires non-empty healthy training data")
        n_cols = X_healthy.shape[1]
        self._medians = np.zeros(n_cols, dtype=np.float64)
        self._scales = np.ones(n_cols, dtype=np.float64)
        self._active_mask = np.array(
            [not c.endswith(_MASK_SUFFIXES) for c in feature_cols],
            dtype=bool,
        )

        for j in range(n_cols):
            if not self._active_mask[j]:
                continue
            col = X_healthy[:, j]
            valid = col[np.isfinite(col)]
            if len(valid) == 0:
                self._active_mask[j] = False
                continue
            med = float(np.median(valid))
            mad = float(np.median(np.abs(valid - med)))
            # Use floor 1e-3 so nearly constant healthy baselines do not explode on tiny jitter.
            self._medians[j] = med
            self._scales[j] = max(1.4826 * mad, 1e-3)

        train_scores = self.score(X_healthy)
        finite_scores = train_scores[np.isfinite(train_scores)]
        if len(finite_scores) > 0:
            self._threshold = max(3.5, float(np.percentile(finite_scores, 99.0)))
        else:
            self._threshold = 3.5

    def score(self, X: np.ndarray) -> np.ndarray:
        if X.shape[0] == 0:
            return np.empty((0,), dtype=np.float64)
        n_rows = X.shape[0]
        scores = np.zeros(n_rows, dtype=np.float64)
        if not np.any(self._active_mask):
            return scores
        sub = X[:, self._active_mask]
        med = self._medians[self._active_mask]
        scl = self._scales[self._active_mask]
        z = np.abs(sub - med) / scl
        z = np.where(np.isfinite(z), z, 0.0)
        return np.max(z, axis=1)

    def predict(self, X: np.ndarray) -> np.ndarray:
        return (self.score(X) > self._threshold).astype(np.int8)


register_detector(RobustZScoreDetector.name, RobustZScoreDetector)
