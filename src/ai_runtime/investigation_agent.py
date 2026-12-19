from __future__ import annotations

from contracts.investigation import EvidenceBundle, InvestigationRequest


def gather_evidence(req: InvestigationRequest) -> EvidenceBundle:
    """Block 2: Investigation Agent (read-only LGTM/DuckDB + arimms_dp)."""
    return EvidenceBundle(incident_id=req.incident_id)
