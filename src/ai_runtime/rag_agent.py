"""Block 3: RAG Agent querying Qdrant hybrid runbooks and verified incident cases."""

from __future__ import annotations

from contracts.v1 import (
    EvidenceBundleV1,
    IncidentSnapshotV1,
    InvestigationRequestV1,
    KnowledgeAnswerV1,
)
from knowledge.retriever import KnowledgeRetriever


def _build_query_and_filters(
    req: InvestigationRequestV1,
    evidence: EvidenceBundleV1,
    snapshot: IncidentSnapshotV1 | None,
) -> tuple[str, str | None, str | None]:
    terms: list[str] = []
    if req.title:
        terms.append(req.title)
    if req.summary:
        terms.append(req.summary)
    for finding in evidence.findings[:6]:
        terms.append(finding.signal_name.replace(".", " ").replace(":", " "))
        terms.append(finding.deviation)

    top_asset_ref = (
        str(evidence.rca_hypotheses[0]["root_asset_ref"])
        if evidence.rca_hypotheses
        else req.asset_ref
    )
    asset_type: str | None = None
    service: str | None = None
    if snapshot is not None and top_asset_ref:
        node = next((n for n in snapshot.asset_graph.nodes if n.ref == top_asset_ref), None)
        if node is not None:
            asset_type = (node.asset_type or node.kind).upper()
            service = node.labels.get("service_name") or node.labels.get("service")
    if asset_type is None and top_asset_ref:
        prefix = top_asset_ref.split(":", 1)[0].upper()
        if prefix in {"WORKLOAD", "RACK", "ROOM", "SITE"}:
            asset_type = prefix
        elif "crac" in top_asset_ref.lower() or "cool" in top_asset_ref.lower():
            asset_type = "COOLING"
        else:
            asset_type = "SERVER"

    return " ".join(terms).strip(), asset_type, service


def retrieve_guidance(
    req: InvestigationRequestV1,
    evidence: EvidenceBundleV1,
    *,
    retriever: KnowledgeRetriever | None = None,
    snapshot: IncidentSnapshotV1 | None = None,
) -> KnowledgeAnswerV1:
    """Query Qdrant hybrid index with hard metadata pre-filtering and abstain-on-miss."""
    if retriever is None:
        return KnowledgeAnswerV1(
            abstained=True,
            abstain_reason="Qdrant retriever not configured.",
        )
    query, asset_type, service = _build_query_and_filters(req, evidence, snapshot)
    if not query:
        return KnowledgeAnswerV1(
            abstained=True,
            abstain_reason="Insufficient query terms from incident or telemetry findings.",
        )
    try:
        return retriever.answer(query, asset_type=asset_type, service=service)
    except Exception as exc:
        return KnowledgeAnswerV1(
            abstained=True,
            abstain_reason=f"Knowledge retrieval unavailable: {type(exc).__name__}",
        )
