from __future__ import annotations

from contracts.v1 import EvidenceBundleV1, InvestigationRequestV1, KnowledgeAnswerV1


def retrieve_guidance(req: InvestigationRequestV1, evidence: EvidenceBundleV1) -> KnowledgeAnswerV1:
    """Block 3: Knowledge / RAG Agent (Qdrant Hybrid Search with abstain-on-missing-evidence)."""
    _ = (req, evidence)
    return KnowledgeAnswerV1(
        abstained=True,
        abstain_reason="Phase 1 scaffold: Qdrant retriever not yet wired.",
    )
