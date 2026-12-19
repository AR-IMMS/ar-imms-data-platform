from __future__ import annotations

from typing import Any


class KnowledgeRetriever:
    """Hybrid search (Dense + BM25 + Metadata Filter + Decay) against Qdrant."""

    def __init__(self, qdrant_url: str = "http://127.0.0.1:6333") -> None:
        self.qdrant_url = qdrant_url

    def search(
        self,
        query: str,
        *,
        collection: str = "runbooks",
        filters: dict[str, Any] | None = None,
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        _ = (query, collection, filters, limit)
        return []
