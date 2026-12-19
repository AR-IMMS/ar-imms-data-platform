from __future__ import annotations

from typing import Sequence

import numpy as np


def _safe_prf1(tp: int, fp: int, fn: int) -> tuple[float, float, float]:
    p = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    r = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2.0 * p * r / (p + r)) if (p + r) > 0 else 0.0
    return float(p), float(r), float(f1)


def _contiguous_segments(arr: np.ndarray) -> list[tuple[int, int]]:
    segs: list[tuple[int, int]] = []
    start: int | None = None
    for i, v in enumerate(arr):
        if int(v) == 1 and start is None:
            start = i
        elif int(v) == 0 and start is not None:
            segs.append((start, i - 1))
            start = None
    if start is not None:
        segs.append((start, len(arr) - 1))
    return segs


def compute_point_metrics(y_true: np.ndarray, y_pred: np.ndarray) -> dict[str, float | int]:
    yt = np.asarray(y_true, dtype=np.int8)
    yp = np.asarray(y_pred, dtype=np.int8)
    tp = int(np.sum((yt == 1) & (yp == 1)))
    fp = int(np.sum((yt == 0) & (yp == 1)))
    fn = int(np.sum((yt == 1) & (yp == 0)))
    p, r, f1 = _safe_prf1(tp, fp, fn)
    return {"precision": p, "recall": r, "f1": f1, "tp": tp, "fp": fp, "fn": fn}


def compute_event_metrics(
    series_pairs: Sequence[tuple[np.ndarray, np.ndarray]],
) -> dict[str, float | int]:
    """Range/event-wise Precision, Recall, F1 over per-experiment/per-entity sequences."""
    total_true = 0
    detected_true = 0
    total_pred = 0
    matched_pred = 0

    for yt_raw, yp_raw in series_pairs:
        yt = np.asarray(yt_raw, dtype=np.int8)
        yp = np.asarray(yp_raw, dtype=np.int8)
        t_segs = _contiguous_segments(yt)
        p_segs = _contiguous_segments(yp)
        total_true += len(t_segs)
        total_pred += len(p_segs)

        for ts, te in t_segs:
            if any(max(ts, ps) <= min(te, pe) for ps, pe in p_segs):
                detected_true += 1
        for ps, pe in p_segs:
            if any(max(ts, ps) <= min(te, pe) for ts, te in t_segs):
                matched_pred += 1

    ep = matched_pred / total_pred if total_pred > 0 else 0.0
    er = detected_true / total_true if total_true > 0 else 0.0
    ef1 = (2.0 * ep * er / (ep + er)) if (ep + er) > 0 else 0.0
    return {
        "event_precision": float(ep),
        "event_recall": float(er),
        "event_f1": float(ef1),
        "detected_events": detected_true,
        "total_events": total_true,
        "fp_events": total_pred - matched_pred,
    }


def compute_point_adjusted_f1(
    series_pairs: Sequence[tuple[np.ndarray, np.ndarray]],
) -> dict[str, float | bool]:
    """Point-Adjusted F1 (flagged explicitly as optimistic per standard AD literature)."""
    if not series_pairs:
        return {"point_adjusted_f1": 0.0, "optimistic_warning": True}
    adj_preds: list[np.ndarray] = []
    trues: list[np.ndarray] = []
    for yt_raw, yp_raw in series_pairs:
        yt = np.asarray(yt_raw, dtype=np.int8)
        yp = np.asarray(yp_raw, dtype=np.int8).copy()
        for ts, te in _contiguous_segments(yt):
            if np.any(yp[ts : te + 1] == 1):
                yp[ts : te + 1] = 1
        trues.append(yt)
        adj_preds.append(yp)

    m = compute_point_metrics(np.concatenate(trues), np.concatenate(adj_preds))
    return {"point_adjusted_f1": float(m["f1"]), "optimistic_warning": True}


def compute_detection_delay_s(
    ts_ms: np.ndarray,
    y_true: np.ndarray,
    y_pred: np.ndarray,
) -> float | None:
    """Detection delay (seconds) from first positive label timestamp to first alarm inside the fault window."""
    ts = np.asarray(ts_ms, dtype=np.int64)
    yt = np.asarray(y_true, dtype=np.int8)
    yp = np.asarray(y_pred, dtype=np.int8)
    pos_idx = np.where(yt == 1)[0]
    if len(pos_idx) == 0:
        return None
    w_start = int(np.min(ts[pos_idx]))
    w_end = int(np.max(ts[pos_idx]))
    alarm_ts = ts[(yp == 1) & (ts >= w_start) & (ts <= w_end)]
    if len(alarm_ts) == 0:
        return None
    return float(int(np.min(alarm_ts)) - w_start) / 1000.0


def compute_false_alarms_per_hour(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    step_ms: int = 15_000,
) -> float:
    yt = np.asarray(y_true, dtype=np.int8)
    yp = np.asarray(y_pred, dtype=np.int8)
    normal_mask = yt == 0
    n_normal = int(np.sum(normal_mask))
    if n_normal == 0:
        return 0.0
    fp = int(np.sum(normal_mask & (yp == 1)))
    normal_hours = (n_normal * step_ms) / 3_600_000.0
    return float(fp / normal_hours) if normal_hours > 0 else 0.0
