from __future__ import annotations

from contracts.investigation import EvidenceBundle, InvestigationRequest, KnowledgeAnswer


def retrieve_guidance(req: InvestigationRequest, evidence: EvidenceBundle) -> KnowledgeAnswer:
    """Block 3: Knowledge / RAG Agent (Qdrant Hybrid Search with abstain-on-missing-evidence)."""
    _ = (req, evidence)
    return KnowledgeAnswer(
        abstained=True,
        abstain_reason="Phase A scaffold: Qdrant retriever not yet wired.",
    )
