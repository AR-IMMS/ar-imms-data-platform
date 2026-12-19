from __future__ import annotations

from contracts.investigation import (
    EvidenceBundle,
    IncidentBrief,
    InvestigationRequest,
    KnowledgeAnswer,
)


def build_incident_brief(
    req: InvestigationRequest,
    evidence: EvidenceBundle,
    knowledge: KnowledgeAnswer,
) -> IncidentBrief:
    """Block 4: Guardrail, citation validation & deterministic fallback."""
    status = "insufficient_evidence" if knowledge.abstained and not evidence.findings else "completed"
    return IncidentBrief(
        incident_id=req.incident_id,
        status=status,
        summary=req.summary or req.title or f"Investigation initialized for {req.incident_id}",
        hypotheses=evidence.rca_hypotheses,
        timeline=evidence.findings,
        checklist=knowledge.action_checklist,
        citations=knowledge.citations,
        missing_data=evidence.missing_data,
    )
