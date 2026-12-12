from __future__ import annotations

from typing import Any

import numpy as np

from arimms_dp.rca.base import BaseRCARanker
from arimms_dp.rca.onset_ranking import onset_entity_scores
from arimms_dp.rca.registry import register_ranker


class TopologyPageRankRanker(BaseRCARanker):
    """MicroRCA-style Personalized PageRank over calls and runs_on dependency edges."""

    name = "topology_pagerank"

    def __init__(self, damping: float = 0.85, max_iter: int = 200, tol: float = 1e-9) -> None:
        self.damping = damping
        self.max_iter = max_iter
        self.tol = tol

    def rank(
        self,
        entity_scores_by_ts: dict[str, list[tuple[int, float]]],
        topology_edges: list[dict[str, Any]],
        onset_ts_ms: int,
        window_ms: int = 60_000,
    ) -> list[tuple[str, float]]:
        raw_scores = onset_entity_scores(entity_scores_by_ts, onset_ts_ms, window_ms=window_ms)

        nodes_set = set(raw_scores.keys())
        for ed in topology_edges:
            nodes_set.add(str(ed["src_entity_id"]))
            nodes_set.add(str(ed["dst_entity_id"]))
        nodes = sorted(nodes_set)
        n = len(nodes)
        if n == 0:
            return []

        idx = {eid: i for i, eid in enumerate(nodes)}
        # Adjacency A[i, j] = weight from node i (symptom) -> node j (potential root cause).
        adj = np.zeros((n, n), dtype=np.float64)

        for ed in topology_edges:
            src = str(ed["src_entity_id"])
            dst = str(ed["dst_entity_id"])
            kind = str(ed.get("kind", "calls"))
            wt = max(1e-6, float(ed.get("weight", 1.0)))
            i, j = idx[src], idx[dst]
            if kind == "calls":
                # Caller (src) suffering latency/errors points toward callee (dst).
                adj[i, j] += wt
            elif kind == "runs_on":
                # Container (src) suffering CPU/thermal/disk points toward host (dst), with minor reverse flow.
                adj[i, j] += wt
                adj[j, i] += 0.35 * wt
            else:
                adj[i, j] += wt

        # Bridge service:<name> <-> container:<host>:<name> when both exist so service calls propagate to containers.
        for eid in nodes:
            if eid.startswith("container:"):
                svc_name = eid.split(":")[-1]
                svc_id = f"service:{svc_name}"
                if svc_id in idx:
                    ci, si = idx[eid], idx[svc_id]
                    adj[si, ci] += 1.0
                    adj[ci, si] += 0.5

        # Row-normalize transition matrix P[i, j]
        P = np.zeros((n, n), dtype=np.float64)
        for i in range(n):
            row_sum = float(np.sum(adj[i]))
            if row_sum > 0:
                P[i] = adj[i] / row_sum
            else:
                # Dangling node teleports back along personalization vector (self-absorbing fallback).
                P[i, i] = 1.0

        # Personalization vector from clipped positive onset anomaly scores.
        pers = np.array([max(0.0, float(raw_scores.get(eid, 0.0))) for eid in nodes], dtype=np.float64)
        p_sum = float(np.sum(pers))
        if p_sum > 0:
            pers /= p_sum
        else:
            pers = np.full(n, 1.0 / n, dtype=np.float64)

        r = pers.copy()
        for _ in range(self.max_iter):
            r_next = self.damping * (r @ P) + (1.0 - self.damping) * pers
            if float(np.sum(np.abs(r_next - r))) < self.tol:
                r = r_next
                break
            r = r_next

        # Combine PageRank centrality with direct anomaly magnitude when an entity is in entity_scores_by_ts.
        ranked = [(nodes[i], float(r[i])) for i in range(n) if nodes[i] in entity_scores_by_ts]
        ranked.sort(key=lambda kv: (-kv[1], kv[0]))
        return ranked


register_ranker(TopologyPageRankRanker.name, TopologyPageRankRanker)
