"""Qdrant hybrid retriever with hard metadata pre-filtering, expiry check, and abstain guard."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from qdrant_client import QdrantClient, models

from contracts.v1 import KnowledgeAnswerV1
from knowledge.embedder import HybridEmbedder, LocalHybridEmbedder, tokenize


def _is_expired(valid_to: str | None, as_of_iso: str | None) -> bool:
    if not valid_to:
        return False
    ref = as_of_iso or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        vt = datetime.fromisoformat(valid_to.replace("Z", "+00:00"))
        now = datetime.fromisoformat(ref.replace("Z", "+00:00"))
        if vt.tzinfo is None:
            vt = vt.replace(tzinfo=timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        return vt < now
    except ValueError:
        return False


def _extract_checklist_steps(text: str, max_steps: int = 5) -> list[str]:
    steps: list[str] = []
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith(("- ", "* ")):
            item = stripped[2:].strip()
            if item and item not in steps:
                steps.append(item)
        if len(steps) >= max_steps:
            break
    return steps


class KnowledgeRetriever:
    """Hybrid search (Dense + Sparse BM25 RRF + hard metadata filter + abstain)."""

    def __init__(
        self,
        qdrant_url: str = "http://127.0.0.1:6333",
        *,
        client: QdrantClient | None = None,
        embedder: HybridEmbedder | None = None,
        min_score: float = 0.20,
        min_lexical_overlap: float = 0.30,
    ) -> None:
        self.qdrant_url = qdrant_url
        self._client = client
        self.embedder: HybridEmbedder = embedder or LocalHybridEmbedder()
        self.min_score = min_score
        self.min_lexical_overlap = min_lexical_overlap

    @property
    def client(self) -> QdrantClient:
        if self._client is None:
            self._client = QdrantClient(url=self.qdrant_url, timeout=15.0)
        return self._client

    def search(
        self,
        query: str,
        *,
        collection: str = "runbooks",
        asset_type: str | None = None,
        service: str | None = None,
        domain: str | None = None,
        env: str | None = "prod",
        as_of_iso: str | None = None,
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        """Run hybrid Dense + Sparse RRF search with hard metadata pre-filtering."""
        if not self.client.collection_exists(collection):
            return []

        must_conditions: list[models.Condition] = []
        if asset_type:
            asset_val = asset_type.strip().upper()
            if asset_val == "ASSET":
                asset_val = "NODE"
            must_conditions.append(
                models.FieldCondition(
                    key="asset_types",
                    match=models.MatchValue(value=asset_val),
                )
            )
        if domain:
            domain_val = domain.strip().lower()
            if collection == "incident_cases" and domain_val != "general":
                must_conditions.append(
                    models.Filter(
                        should=[
                            models.FieldCondition(
                                key="domain",
                                match=models.MatchValue(value=domain_val),
                            ),
                            models.FieldCondition(
                                key="domain",
                                match=models.MatchValue(value="general"),
                            ),
                        ]
                    )
                )
            else:
                must_conditions.append(
                    models.FieldCondition(
                        key="domain",
                        match=models.MatchValue(value=domain_val),
                    )
                )
        if service:
            must_conditions.append(
                models.Filter(
                    should=[
                        models.FieldCondition(
                            key="services",
                            match=models.MatchValue(value=service),
                        ),
                        models.IsEmptyCondition(is_empty=models.PayloadField(key="services")),
                    ]
                )
            )
        if env:
            must_conditions.append(
                models.FieldCondition(key="env", match=models.MatchValue(value=env))
            )

        query_filter = models.Filter(must=must_conditions) if must_conditions else None
        dense, sp_idx, sp_val = self.embedder.embed(query)
        q_tokens = set(tokenize(query))

        result = self.client.query_points(
            collection_name=collection,
            prefetch=[
                models.Prefetch(
                    query=dense,
                    using="dense",
                    filter=query_filter,
                    limit=max(limit * 3, 10),
                ),
                models.Prefetch(
                    query=models.SparseVector(indices=sp_idx, values=sp_val),
                    using="sparse",
                    filter=query_filter,
                    limit=max(limit * 3, 10),
                ),
            ],
            query=models.FusionQuery(fusion=models.Fusion.RRF),
            limit=limit,
            with_payload=True,
        )

        hits: list[dict[str, Any]] = []
        for point in result.points:
            payload = dict(point.payload or {})
            if _is_expired(payload.get("valid_to"), as_of_iso):
                continue
            doc_text = f"{payload.get('title', '')} {payload.get('section', '')} {payload.get('text', '')}"
            d_tokens = set(tokenize(doc_text))
            overlap = (len(q_tokens & d_tokens) / max(1, len(q_tokens))) if q_tokens else 0.0
            hits.append({
                "collection": collection,
                "score": round(float(point.score), 4),
                "lexical_overlap": round(overlap, 4),
                **payload,
            })
        return hits

    def answer(
        self,
        query: str,
        *,
        asset_type: str | None = None,
        service: str | None = None,
        domain: str | None = None,
        env: str | None = "prod",
        as_of_iso: str | None = None,
        limit: int = 5,
    ) -> KnowledgeAnswerV1:
        """Query both ``runbooks`` and ``incident_cases`` and abstain when ungrounded."""
        runbook_hits = self.search(
            query,
            collection="runbooks",
            asset_type=asset_type,
            service=service,
            domain=domain,
            env=env,
            as_of_iso=as_of_iso,
            limit=limit,
        )
        case_hits = self.search(
            query,
            collection="incident_cases",
            asset_type=asset_type,
            service=service,
            domain=domain,
            env=env,
            as_of_iso=as_of_iso,
            limit=limit,
        )
        combined = sorted(
            [*runbook_hits, *case_hits],
            key=lambda h: (h["score"], h["lexical_overlap"]),
            reverse=True,
        )
        is_semantic = bool(getattr(self.embedder, "is_semantic", False))
        grounded = [
            h
            for h in combined
            if h["score"] >= self.min_score
            and (is_semantic or h["lexical_overlap"] >= self.min_lexical_overlap)
        ]
        if not grounded:
            return KnowledgeAnswerV1(
                abstained=True,
                abstain_reason="No runbook or verified incident case met retrieval relevance threshold.",
            )

        citations: list[dict[str, Any]] = []
        checklist: list[str] = []
        # Prefer remediation/diagnostic sections first when extracting actionable steps.
        ordered = sorted(
            grounded,
            key=lambda h: (
                0 if "remediation" in str(h.get("section", "")).lower() else 1,
                -h["score"],
            ),
        )
        for hit in ordered[:limit]:
            citations.append({
                "collection": hit["collection"],
                "doc_id": hit.get("doc_id"),
                "chunk_id": hit.get("chunk_id"),
                "title": hit.get("title"),
                "section": hit.get("section"),
                "score": hit["score"],
                "source_uri": hit.get("source_uri"),
            })
            for step in _extract_checklist_steps(str(hit.get("text") or "")):
                if step not in checklist and len(checklist) < 6:
                    checklist.append(step)

        return KnowledgeAnswerV1(
            abstained=False,
            citations=citations,
            action_checklist=checklist,
        )
