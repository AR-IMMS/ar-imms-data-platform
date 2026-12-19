from __future__ import annotations

from contracts.manifest import IncidentCase
from knowledge.indexer import IndexStats, KnowledgeIndexer


def promote_verified_incident(
    indexer: KnowledgeIndexer,
    case: IncidentCase,
    collection: str = "incident_cases",
) -> IndexStats:
    """Promote an engineer-verified IncidentCase to Qdrant (prevents memory poisoning)."""
    return indexer.index_incident_case(case, collection=collection)
