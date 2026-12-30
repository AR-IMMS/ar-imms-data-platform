"""Golden evaluation runner for linked runbooks, verified incident cases, and intent routing."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from qdrant_client import QdrantClient

from ai_runtime.harness.runner import classify_intent
from contracts.v1 import IncidentCaseV1
from knowledge.embedder import HybridEmbedder, LocalHybridEmbedder
from knowledge.indexer import KnowledgeIndexer
from knowledge.retriever import KnowledgeRetriever


@dataclass
class GoldenEvalResult:
    """Aggregate evaluation metrics and failure diagnostics for a golden set."""

    total_cases: int
    in_domain_cases: int
    abstain_cases: int
    recall_at_3: float
    recall_at_5: float
    mrr: float
    intent_accuracy: float
    abstain_precision: float
    abstain_recall: float
    failures: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_cases": self.total_cases,
            "in_domain_cases": self.in_domain_cases,
            "abstain_cases": self.abstain_cases,
            "recall_at_3": round(self.recall_at_3, 4),
            "recall_at_5": round(self.recall_at_5, 4),
            "mrr": round(self.mrr, 4),
            "intent_accuracy": round(self.intent_accuracy, 4),
            "abstain_precision": round(self.abstain_precision, 4),
            "abstain_recall": round(self.abstain_recall, 4),
            "failures": self.failures,
        }


def _match_expected(doc_id: str | None, expected: set[str]) -> bool:
    if not doc_id:
        return False
    if doc_id in expected:
        return True
    if doc_id.startswith("case:") and doc_id[5:] in expected:
        return True
    return f"case:{doc_id}" in expected


def evaluate_golden_set(
    *,
    runbooks_dir: Path,
    synthetic_cases_path: Path,
    golden_path: Path,
    embedder: HybridEmbedder | None = None,
    min_score: float = 0.20,
    min_lexical_overlap: float = 0.30,
) -> GoldenEvalResult:
    """Sync runbooks + verified cases into Qdrant ``:memory:`` and score the golden set."""
    active_embedder = embedder or LocalHybridEmbedder()
    client = QdrantClient(":memory:")
    indexer = KnowledgeIndexer(client=client, embedder=active_embedder)
    indexer.sync_runbooks_dir(runbooks_dir, collection="runbooks")

    raw_cases = json.loads(synthetic_cases_path.read_text(encoding="utf-8"))
    for raw_case in raw_cases:
        case = IncidentCaseV1.model_validate(raw_case)
        indexer.index_incident_case(case, collection="incident_cases")

    retriever = KnowledgeRetriever(
        client=client,
        embedder=active_embedder,
        min_score=min_score,
        min_lexical_overlap=min_lexical_overlap,
    )

    golden_items: list[dict[str, Any]] = json.loads(golden_path.read_text(encoding="utf-8"))
    in_domain_total = 0
    abstain_total = 0
    hits_at_3 = 0
    hits_at_5 = 0
    mrr_sum = 0.0
    intent_correct = 0

    tp_abstain = 0
    fp_abstain = 0
    fn_abstain = 0
    failures: list[dict[str, Any]] = []

    for item in golden_items:
        cid = str(item["id"])
        query = str(item["query"])
        asset_type = item.get("asset_type")
        domain = item.get("domain")
        expected_ids = {str(x) for x in item.get("expected_doc_ids", [])}
        expected_intent = str(item["expected_intent"])
        should_abstain = bool(item.get("should_abstain", False))

        predicted_intent = classify_intent(query)
        if predicted_intent == expected_intent:
            intent_correct += 1
        else:
            failures.append({
                "id": cid,
                "kind": "intent_mismatch",
                "expected": expected_intent,
                "predicted": predicted_intent,
                "query": query,
            })

        ans = retriever.answer(
            query,
            asset_type=asset_type,
            domain=domain,
            limit=5,
        )
        if should_abstain:
            abstain_total += 1
            if ans.abstained:
                tp_abstain += 1
            else:
                fn_abstain += 1
                failures.append({
                    "id": cid,
                    "kind": "missed_abstain",
                    "citations": [c.get("doc_id") for c in ans.citations],
                    "query": query,
                })
            continue

        in_domain_total += 1
        if ans.abstained:
            fp_abstain += 1

        # Rank unique doc_ids from combined hybrid search (runbooks + incident_cases).
        rb_hits = retriever.search(
            query, collection="runbooks", asset_type=asset_type, domain=domain, limit=5
        )
        case_hits = retriever.search(
            query, collection="incident_cases", asset_type=asset_type, domain=domain, limit=5
        )
        ranked_hits = sorted(
            [*rb_hits, *case_hits],
            key=lambda h: (h["score"], h["lexical_overlap"]),
            reverse=True,
        )
        seen_docs: list[str] = []
        for h in ranked_hits:
            did = str(h.get("doc_id") or "")
            if did and did not in seen_docs:
                seen_docs.append(did)

        first_rank = 0
        for idx, did in enumerate(seen_docs, start=1):
            if _match_expected(did, expected_ids):
                first_rank = idx
                break

        if 1 <= first_rank <= 3:
            hits_at_3 += 1
        if 1 <= first_rank <= 5:
            hits_at_5 += 1
        if first_rank > 0:
            mrr_sum += 1.0 / first_rank
        else:
            failures.append({
                "id": cid,
                "kind": "retrieval_miss",
                "expected": sorted(expected_ids),
                "got": seen_docs[:5],
                "query": query,
            })

    total = len(golden_items)
    recall_3 = hits_at_3 / max(1, in_domain_total)
    recall_5 = hits_at_5 / max(1, in_domain_total)
    mrr = mrr_sum / max(1, in_domain_total)
    intent_acc = intent_correct / max(1, total)
    abstain_prec = tp_abstain / max(1, tp_abstain + fp_abstain)
    abstain_rec = tp_abstain / max(1, tp_abstain + fn_abstain)

    return GoldenEvalResult(
        total_cases=total,
        in_domain_cases=in_domain_total,
        abstain_cases=abstain_total,
        recall_at_3=recall_3,
        recall_at_5=recall_5,
        mrr=mrr,
        intent_accuracy=intent_acc,
        abstain_precision=abstain_prec,
        abstain_recall=abstain_rec,
        failures=failures,
    )
