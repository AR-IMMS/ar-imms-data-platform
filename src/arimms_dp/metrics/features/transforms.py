from __future__ import annotations

import numpy as np


def trailing_rolling_mean(values: np.ndarray, window_steps: int) -> np.ndarray:
    """Strictly causal trailing mean over [i - window_steps + 1, i]."""
    n = len(values)
    out = np.full(n, np.nan, dtype=np.float64)
    w = max(1, int(window_steps))
    for i in range(n):
        lo = max(0, i - w + 1)
        win = values[lo : i + 1]
        valid = win[~np.isnan(win)]
        if len(valid) > 0:
            out[i] = float(np.mean(valid))
    return out


def trailing_rolling_std(values: np.ndarray, window_steps: int) -> np.ndarray:
    """Strictly causal trailing std over [i - window_steps + 1, i]."""
    n = len(values)
    out = np.full(n, np.nan, dtype=np.float64)
    w = max(1, int(window_steps))
    for i in range(n):
        lo = max(0, i - w + 1)
        win = values[lo : i + 1]
        valid = win[~np.isnan(win)]
        if len(valid) >= 2:
            out[i] = float(np.std(valid, ddof=0))
        elif len(valid) == 1:
            out[i] = 0.0
    return out


def trailing_robust_zscore(values: np.ndarray, window_steps: int, eps: float = 1e-6) -> np.ndarray:
    """Strictly causal median/MAD z-score using ONLY samples in [i - window_steps + 1, i]."""
    n = len(values)
    out = np.full(n, np.nan, dtype=np.float64)
    w = max(1, int(window_steps))
    for i in range(n):
        x = values[i]
        if np.isnan(x):
            continue
        lo = max(0, i - w + 1)
        win = values[lo : i + 1]
        valid = win[~np.isnan(win)]
        if len(valid) == 0:
            continue
        med = float(np.median(valid))
        mad = float(np.median(np.abs(valid - med)))
        scale = max(1.4826 * mad, eps)
        out[i] = (float(x) - med) / scale
    return out


def causal_delta(values: np.ndarray, lag: int) -> np.ndarray:
    """Strictly causal difference x[i] - x[i - lag]."""
    n = len(values)
    out = np.full(n, np.nan, dtype=np.float64)
    k = int(lag)
    if k <= 0 or k >= n:
        return out
    for i in range(k, n):
        if not np.isnan(values[i]) and not np.isnan(values[i - k]):
            out[i] = float(values[i] - values[i - k])
    return out


def causal_ewma_slope(
    values: np.ndarray,
    alpha: float = 0.3,
    window_steps: int = 4,
) -> np.ndarray:
    """Strictly causal rate-of-rise of the trailing EWMA over ``window_steps``.

    Designed for slow thermal drift and sustained resource ramp-ups where
    instantaneous Z-score breaches fire late. Perturbing samples at indices
    ``j > i`` never changes output at index ``i``.

    Args:
        values: 1-D numeric series (may contain NaNs for missing observations).
        alpha: EWMA smoothing factor in ``(0, 1]``.
        window_steps: Positive lag step count used to compute the slope.

    Returns:
        Array of the same length containing the causal EWMA slope per step.
    """
    n = len(values)
    out = np.full(n, np.nan, dtype=np.float64)
    if n == 0:
        return out
    a = float(min(1.0, max(1e-3, alpha)))
    lag = max(1, int(window_steps))

    ewma = np.full(n, np.nan, dtype=np.float64)
    prev = np.nan
    for i in range(n):
        x = values[i]
        if np.isnan(x):
            ewma[i] = prev
            continue
        if np.isnan(prev):
            prev = float(x)
        else:
            prev = a * float(x) + (1.0 - a) * prev
        ewma[i] = prev

    for i in range(lag, n):
        if not np.isnan(ewma[i]) and not np.isnan(ewma[i - lag]):
            out[i] = float((ewma[i] - ewma[i - lag]) / lag)
    return out
