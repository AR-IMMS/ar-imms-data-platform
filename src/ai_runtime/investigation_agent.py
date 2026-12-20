from __future__ import annotations

from contracts.v1 import EvidenceBundleV1, InvestigationRequestV1


def gather_evidence(req: InvestigationRequestV1) -> EvidenceBundleV1:
    """Block 2: Investigation Agent (reads IncidentSnapshotV1 and runs arimms_dp)."""
    return EvidenceBundleV1(incident_id=req.incident_id)
