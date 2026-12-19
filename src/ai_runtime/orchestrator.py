from __future__ import annotations

from ai_runtime.brief_builder import build_incident_brief
from ai_runtime.investigation_agent import gather_evidence
from ai_runtime.rag_agent import retrieve_guidance
from contracts.investigation import IncidentBrief, InvestigationRequest

MAX_ROUNDS = 2
MAX_TOOL_CALLS = 16
DEADLINE_SECONDS = 90


def run_investigation(req: InvestigationRequest) -> IncidentBrief:
    """Block 1: Orchestration SRE Agent (Phase B will wire LangGraph state machine)."""
    evidence = gather_evidence(req)
    knowledge = retrieve_guidance(req, evidence)
    return build_incident_brief(req, evidence, knowledge)
