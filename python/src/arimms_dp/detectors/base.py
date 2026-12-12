from __future__ import annotations

from abc import ABC, abstractmethod

import numpy as np


class BaseDetector(ABC):
    name: str = ""

    @abstractmethod
    def fit(self, X_healthy: np.ndarray, feature_cols: list[str], seed: int = 42) -> None:
        """Fit detector strictly on healthy training samples (y_anomaly == 0)."""

    @abstractmethod
    def score(self, X: np.ndarray) -> np.ndarray:
        """Return continuous anomaly score per row (higher = more anomalous)."""

    @abstractmethod
    def predict(self, X: np.ndarray) -> np.ndarray:
        """Return binary alarm predictions (0 or 1) per row."""
