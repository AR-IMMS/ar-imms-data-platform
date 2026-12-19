from __future__ import annotations

from typing import TYPE_CHECKING, Any

import numpy as np

if TYPE_CHECKING:
    from sklearn.ensemble import IsolationForest

from arimms_dp.metrics.detectors.base import BaseDetector
from arimms_dp.metrics.detectors.registry import register_detector


class IsolationForestDetector(BaseDetector):
    name = "isolation_forest"

    def __init__(self) -> None:
        self._medians: np.ndarray = np.empty(0)
        self._model: Any = None
        self._threshold: float = 0.0

    def _impute(self, X: np.ndarray) -> np.ndarray:
        out = X.copy()
        for j in range(out.shape[1]):
            bad = ~np.isfinite(out[:, j])
            if np.any(bad):
                out[bad, j] = self._medians[j]
        return out

    def fit(self, X_healthy: np.ndarray, feature_cols: list[str], seed: int = 42) -> None:
        _ = feature_cols
        if X_healthy.shape[0] == 0:
            raise ValueError("IsolationForestDetector requires non-empty healthy training data")
        n_cols = X_healthy.shape[1]
        self._medians = np.zeros(n_cols, dtype=np.float64)
        for j in range(n_cols):
            col = X_healthy[:, j]
            valid = col[np.isfinite(col)]
            self._medians[j] = float(np.median(valid)) if len(valid) > 0 else 0.0

        from sklearn.ensemble import IsolationForest

        X_imp = self._impute(X_healthy)
        self._model = IsolationForest(
            n_estimators=100,
            random_state=seed,
            contamination="auto",
            n_jobs=1,
        )
        self._model.fit(X_imp)
        train_scores = self.score(X_healthy)
        self._threshold = float(np.percentile(train_scores, 98.0)) if len(train_scores) > 0 else 0.0

    def score(self, X: np.ndarray) -> np.ndarray:
        if X.shape[0] == 0:
            return np.empty((0,), dtype=np.float64)
        if self._model is None:
            raise RuntimeError("IsolationForestDetector must be fitted before score()")
        X_imp = self._impute(X)
        # Negate decision_function so higher means more anomalous.
        return -self._model.decision_function(X_imp)

    def predict(self, X: np.ndarray) -> np.ndarray:
        return (self.score(X) > self._threshold).astype(np.int8)


register_detector(IsolationForestDetector.name, IsolationForestDetector)
