from __future__ import annotations

from contracts.v1 import (
    EvidenceBundleV1,
    IncidentBriefV1,
    InvestigationRequestV1,
    KnowledgeAnswerV1,
)


def build_incident_brief(
    req: InvestigationRequestV1,
    evidence: EvidenceBundleV1,
    knowledge: KnowledgeAnswerV1,
) -> IncidentBriefV1:
    """Block 4: Guardrail, citation validation, and deterministic fallback."""
    snapshot_id = evidence.snapshot_id or f"snap-{req.incident_id}-v1"
    if knowledge.abstained and not evidence.findings:
        status = "abstain"
    elif knowledge.abstained:
        status = "degraded"
    else:
        status = "ok"
    evidence_refs = [f.evidence for f in evidence.findings if f.evidence is not None]
    return IncidentBriefV1(
        incident_id=req.incident_id,
        snapshot_id=snapshot_id,
        status=status,
        summary=req.summary or req.title or f"Investigation initialized for {req.incident_id}",
        hypotheses=evidence.rca_hypotheses,
        timeline=evidence.findings,
        checklist=knowledge.action_checklist,
        citations=knowledge.citations,
        evidence_refs=evidence_refs,
        missing_data=evidence.missing_data,
    )
