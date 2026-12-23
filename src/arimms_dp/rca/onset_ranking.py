from __future__ import annotations

import math
from typing import Any

from arimms_dp.rca.base import BaseRCARanker
from arimms_dp.rca.registry import register_ranker


def onset_entity_scores(
    entity_scores_by_ts: dict[str, list[tuple[int, float]]],
    onset_ts_ms: int,
    window_ms: int = 60_000,
    *,
    decay_ms: int = 90_000,
) -> dict[str, float]:
    """Aggregate entity anomaly strengths with smooth causal decay from ``onset_ts_ms``.

    Avoids awarding full weight to late downstream victims while applying a mild
    corroboration bonus when multiple independent signals fire on the same entity.
    """
    _ = window_ms
    out: dict[str, float] = {}
    denom = max(1.0, float(decay_ms))
    for eid, series in entity_scores_by_ts.items():
        if not series:
            out[eid] = 0.0
            continue
        weighted_vals: list[float] = []
        for ts, s in series:
            strength = max(0.0, float(s))
            if onset_ts_ms > 0:
                delay = max(0, int(ts) - onset_ts_ms)
                strength *= math.exp(-delay / denom)
            weighted_vals.append(strength)
        peak = max(weighted_vals)
        extra = len(weighted_vals) - 1
        out[eid] = peak * (1.0 + 0.15 * math.log1p(max(0, extra)))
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
