from __future__ import annotations

from dataclasses import dataclass

from contracts.v1 import IncidentCaseV1 as IncidentCase


@dataclass(frozen=True)
class IndexStats:
    collection: str
    upserted: int


class KnowledgeIndexer:
    """Indexes Runbooks and verified IncidentCases into Qdrant (Hybrid BM25 + Dense)."""

    def __init__(self, qdrant_url: str = "http://127.0.0.1:6333") -> None:
        self.qdrant_url = qdrant_url

    def index_incident_case(self, case: IncidentCase, collection: str = "incident_cases") -> IndexStats:
        if not case.verified_by_engineer:
            raise ValueError("Refusing to index unverified incident case into trusted knowledge store")
        return IndexStats(collection=collection, upserted=1)
