"""Block 6: Topology-aware Personalized PageRank RCA ranker (4 active edges, no PDU/powered_by)."""

from __future__ import annotations

from typing import Any

import numpy as np

from arimms_dp.rca.base import BaseRCARanker
from arimms_dp.rca.onset_ranking import onset_entity_scores
from arimms_dp.rca.registry import register_ranker

_PHYSICAL_ANCESTOR_PREFIXES = ("rack:", "room:", "site:")


class TopologyPageRankRanker(BaseRCARanker):
    """MicroRCA-style Personalized PageRank over active Data Platform dependency edges.

    Supported active edge directions (symptom node -> candidate root cause):
    - ``calls`` / ``depends_on``: caller (``src``) -> callee (``dst``).
    - ``runs_on``: workload/container (``src``) -> host (``dst``), minor reverse flow.
    - ``cooled_by``: rack/server (``src``) -> cooling asset (``dst``), minor reverse flow.
    - ``contains``: child (``dst``) -> shared container parent (``src``), minor reverse flow.
    """

    name = "topology_pagerank"

    def __init__(self, damping: float = 0.65, max_iter: int = 200, tol: float = 1e-9) -> None:
        self.damping = damping
        self.max_iter = max_iter
        self.tol = tol

    def rank(
        self,
        entity_scores_by_ts: dict[str, list[tuple[int, float]]],
        topology_edges: list[dict[str, Any]],
        onset_ts_ms: int,
        window_ms: int = 60_000,
        *,
        include_uninstrumented: bool = False,
    ) -> list[tuple[str, float]]:
        raw_scores = onset_entity_scores(entity_scores_by_ts, onset_ts_ms, window_ms=window_ms)

        nodes_set = set(raw_scores.keys())
        for ed in topology_edges:
            if str(ed.get("kind") or "") == "powered_by":
                continue
            nodes_set.add(str(ed["src_entity_id"]))
            nodes_set.add(str(ed["dst_entity_id"]))
        nodes = sorted(nodes_set)
        n = len(nodes)
        if n == 0:
            return []

        idx = {eid: i for i, eid in enumerate(nodes)}
        adj = np.zeros((n, n), dtype=np.float64)

        # Count anomalous children per container parent so single-host faults do not
        # artificially promote an uninstrumented Rack/Room above the actual faulty node.
        anomalous_children_by_parent: dict[str, int] = {}
        active_nodes = {k for k, v in raw_scores.items() if v > 0}
        # Include direct hosts of anomalous workloads via runs_on edges.
        anomalous_hosts = set(active_nodes)
        for ed in topology_edges:
            if str(ed.get("kind") or "") == "runs_on" and str(ed["src_entity_id"]) in active_nodes:
                anomalous_hosts.add(str(ed["dst_entity_id"]))
        for ed in topology_edges:
            if str(ed.get("kind") or "") == "contains":
                src, dst = str(ed["src_entity_id"]), str(ed["dst_entity_id"])
                if dst in anomalous_hosts:
                    anomalous_children_by_parent[src] = anomalous_children_by_parent.get(src, 0) + 1

        for ed in topology_edges:
            kind = str(ed.get("kind", "calls"))
            if kind == "powered_by":
                continue
            src = str(ed["src_entity_id"])
            dst = str(ed["dst_entity_id"])
            wt = max(1e-6, float(ed.get("weight", 1.0)))
            i, j = idx[src], idx[dst]
            if kind in {"calls", "depends_on"}:
                adj[i, j] += wt
            elif kind == "runs_on":
                # Keep workload faults anchored on the workload when its host is healthy.
                run_w = 0.75 * wt if dst in active_nodes else 0.35 * wt
                adj[i, j] += run_w
                adj[j, i] += 0.25 * wt
            elif kind == "cooled_by":
                adj[i, j] += wt
                adj[j, i] += 0.2 * wt
            elif kind == "contains":
                # Escalate UP to a shared Rack/Room parent strongly only when 2+ children fail.
                shared_count = anomalous_children_by_parent.get(src, 0)
                up_scale = 1.0 if shared_count >= 2 else 0.15
                adj[j, i] += up_scale * wt
                adj[i, j] += 0.1 * wt
            else:
                adj[i, j] += wt

        # Mild self-retention prevents isolated anomalous nodes from losing all mass to neighbors.
        for eid in active_nodes:
            i = idx[eid]
            adj[i, i] += 0.5

        # Bridge service:<name> <-> container:<host>:<name> for legacy L1/L2 offline graphs.
        for eid in nodes:
            if eid.startswith("container:"):
                svc_name = eid.split(":")[-1]
                svc_id = f"service:{svc_name}"
                if svc_id in idx:
                    ci, si = idx[eid], idx[svc_id]
                    adj[si, ci] += 1.0
                    adj[ci, si] += 0.5

        P = np.zeros((n, n), dtype=np.float64)
        for i in range(n):
            row_sum = float(np.sum(adj[i]))
            if row_sum > 0:
                P[i] = adj[i] / row_sum
            else:
                P[i, i] = 1.0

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

        def _is_eligible(eid: str) -> bool:
            if eid in entity_scores_by_ts:
                return True
            if not include_uninstrumented:
                return False
            # Keep physical/cooling ancestors (rack/room/site/asset:*) while skipping bridge service:* nodes.
            return eid.startswith(_PHYSICAL_ANCESTOR_PREFIXES) or eid.startswith("asset:")

        ranked = [(nodes[i], float(r[i])) for i in range(n) if _is_eligible(nodes[i])]
        ranked.sort(key=lambda kv: (-kv[1], kv[0]))
        return ranked


register_ranker(TopologyPageRankRanker.name, TopologyPageRankRanker)
