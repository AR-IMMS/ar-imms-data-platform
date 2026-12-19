from __future__ import annotations

from typing import Any

from arimms_dp.rca.base import BaseRCARanker
from arimms_dp.rca.registry import register_ranker


def onset_entity_scores(
    entity_scores_by_ts: dict[str, list[tuple[int, float]]],
    onset_ts_ms: int,
    window_ms: int = 60_000,
) -> dict[str, float]:
    out: dict[str, float] = {}
    end_ms = onset_ts_ms + window_ms
    for eid, series in entity_scores_by_ts.items():
        if onset_ts_ms > 0:
            win_vals = [float(s) for ts, s in series if onset_ts_ms <= ts <= end_ms]
        else:
            win_vals = []
        if not win_vals:
            win_vals = [float(s) for _, s in series]
        out[eid] = max(win_vals) if win_vals else 0.0
    return out


class OnsetMagnitudeRanker(BaseRCARanker):
    name = "onset_magnitude"

    def rank(
        self,
        entity_scores_by_ts: dict[str, list[tuple[int, float]]],
        topology_edges: list[dict[str, Any]],
        onset_ts_ms: int,
        window_ms: int = 60_000,
    ) -> list[tuple[str, float]]:
        _ = topology_edges
        scores = onset_entity_scores(entity_scores_by_ts, onset_ts_ms, window_ms=window_ms)
        return sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))


register_ranker(OnsetMagnitudeRanker.name, OnsetMagnitudeRanker)
