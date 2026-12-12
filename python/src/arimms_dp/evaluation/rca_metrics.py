from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence


@dataclass(frozen=True)
class RCACase:
    experiment_key: str
    ranked_entities: list[str]
    root_cause: str
    affected: set[str]


def compute_rca_metrics(
    cases: Sequence[RCACase],
    k_values: Sequence[int] = (1, 3, 5),
) -> dict[str, object]:
    """Compute AC@K (Top-K Accuracy), Precision@K, Avg@K, and MRR."""
    valid_cases = [c for c in cases if c.root_cause]
    n = len(valid_cases)
    ks = sorted({int(k) for k in k_values if int(k) >= 1})
    if n == 0:
        return {
            "num_cases": 0,
            "ac_at_k": {str(k): 0.0 for k in ks},
            "precision_at_k": {str(k): 0.0 for k in ks},
            "avg_at_k": {str(k): 0.0 for k in ks},
            "mrr": 0.0,
        }

    ac_at: dict[int, float] = {}
    prec_at: dict[int, float] = {}
    avg_at: dict[int, float] = {}

    max_k = max(ks) if ks else 1
    ac_per_j: dict[int, float] = {}
    for j in range(1, max_k + 1):
        hits = sum(1 for c in valid_cases if c.root_cause in c.ranked_entities[:j])
        ac_per_j[j] = hits / n

    for k in ks:
        ac_at[k] = float(ac_per_j[k])
        p_sum = 0.0
        for c in valid_cases:
            relevant = {c.root_cause} | set(c.affected)
            top_k = set(c.ranked_entities[:k])
            p_sum += len(top_k & relevant) / float(k)
        prec_at[k] = float(p_sum / n)
        avg_at[k] = float(sum(ac_per_j[j] for j in range(1, k + 1)) / float(k))

    rr_sum = 0.0
    for c in valid_cases:
        if c.root_cause in c.ranked_entities:
            rank = c.ranked_entities.index(c.root_cause) + 1
            rr_sum += 1.0 / float(rank)

    return {
        "num_cases": n,
        "ac_at_k": {str(k): ac_at[k] for k in ks},
        "precision_at_k": {str(k): prec_at[k] for k in ks},
        "avg_at_k": {str(k): avg_at[k] for k in ks},
        "mrr": float(rr_sum / n),
    }
