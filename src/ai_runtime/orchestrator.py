"""Block 1: LangGraph Orchestrator (hard-capped at 2 rounds, 90s deadline, degraded fallback)."""

from __future__ import annotations

import time
from typing import Any, Literal, TypedDict

from langgraph.graph import END, START, StateGraph

from ai_runtime.brief_builder import build_incident_brief
from ai_runtime.investigation_agent import gather_evidence_from_snapshot
from ai_runtime.llm import BriefSynthesizerLLM
from ai_runtime.rag_agent import retrieve_guidance
from contracts.v1 import (
    EvidenceBundleV1,
    EvidenceRequestV1,
    IncidentBriefV1,
    IncidentSnapshotV1,
    InvestigationRequestV1,
    KnowledgeAnswerV1,
    SnapshotDataV1,
    SnapshotProviderPort,
)
from knowledge.retriever import KnowledgeRetriever

MAX_ROUNDS = 2
MAX_TOOL_CALLS = 16
DEADLINE_SECONDS = 90


class _InvestigationState(TypedDict, total=False):
    req: InvestigationRequestV1
    round: int
    deadline_ts: float
    snapshot: IncidentSnapshotV1
    snapshot_data: SnapshotDataV1
    evidence: EvidenceBundleV1
    knowledge: KnowledgeAnswerV1
    evidence_request: EvidenceRequestV1 | None
    brief: IncidentBriefV1


def _should_expand_round2(state: _InvestigationState) -> Literal["expand", "finalize"]:
    if state.get("round", 1) >= MAX_ROUNDS:
        return "finalize"
    if time.monotonic() >= state.get("deadline_ts", float("inf")):
        return "finalize"
    evidence = state.get("evidence")
    snapshot = state.get("snapshot")
    if evidence is None or snapshot is None:
        return "finalize"
    # Trigger fixed 6h Round-2 expansion when Round-1 lacked anomalies or used fallback baseline.
    needs_wider = (
        not evidence.findings
        or "macro_baseline_fallback" in evidence.missing_data
        or any("metrics_meso" in m for m in snapshot.missing_sources)
    )
    return "expand" if needs_wider else "finalize"


def run_investigation(
    req: InvestigationRequestV1,
    *,
    snapshot_provider: SnapshotProviderPort | None = None,
    retriever: KnowledgeRetriever | None = None,
    llm: BriefSynthesizerLLM | None = None,
    release_id: str | None = None,
    deadline_seconds: int = DEADLINE_SECONDS,
) -> IncidentBriefV1:
    """Execute the LangGraph <= 2-round investigation workflow and return ``IncidentBriefV1``."""
    deadline_ts = time.monotonic() + max(1, deadline_seconds)

    def node_build_v1(state: _InvestigationState) -> dict[str, Any]:
        if snapshot_provider is None:
            empty_bundle = EvidenceBundleV1(incident_id=state["req"].incident_id)
            return {
                "round": 1,
                "evidence": empty_bundle,
                "knowledge": KnowledgeAnswerV1(
                    abstained=True,
                    abstain_reason="SnapshotProvider not configured.",
                ),
            }
        snap, data = snapshot_provider.build_v1(state["req"])
        return {"round": 1, "snapshot": snap, "snapshot_data": data}

    def node_analyze_and_retrieve(state: _InvestigationState) -> dict[str, Any]:
        if "snapshot" not in state or "snapshot_data" not in state:
            return {}
        evidence = gather_evidence_from_snapshot(state["snapshot"], state["snapshot_data"])
        knowledge = retrieve_guidance(
            state["req"],
            evidence,
            retriever=retriever,
            snapshot=state["snapshot"],
        )
        return {"evidence": evidence, "knowledge": knowledge}

    def node_expand_v2(state: _InvestigationState) -> dict[str, Any]:
        if snapshot_provider is None or "snapshot" not in state:
            return {"round": MAX_ROUNDS}
        base = state["snapshot"]
        missing_sigs: list[Literal["metrics", "logs", "traces", "events"]] = ["metrics"]
        if any("logs" in m for m in base.missing_sources):
            missing_sigs.append("logs")
        ev_req = EvidenceRequestV1(
            incident_id=base.incident_id,
            base_snapshot_id=base.snapshot_id,
            round=2,
            missing_sources=missing_sigs,
            requested_horizon="6h",
            target_asset_refs=[n.ref for n in base.asset_graph.nodes],
            reason="Round-1 lacked conclusive findings or clean T-24h baseline.",
        )
        snap_v2, data_v2 = snapshot_provider.build_v2(base, ev_req)
        return {
            "round": MAX_ROUNDS,
            "snapshot": snap_v2,
            "snapshot_data": data_v2,
            "evidence_request": ev_req,
        }

    def node_build_brief(state: _InvestigationState) -> dict[str, Any]:
        brief = build_incident_brief(
            state["req"],
            state.get("evidence", EvidenceBundleV1(incident_id=state["req"].incident_id)),
            state.get(
                "knowledge",
                KnowledgeAnswerV1(abstained=True, abstain_reason="Knowledge skipped."),
            ),
            snapshot=state.get("snapshot"),
            llm=llm,
            release_id=release_id,
        )
        return {"brief": brief}

    graph = StateGraph(_InvestigationState)
    graph.add_node("build_v1", node_build_v1)
    graph.add_node("analyze_and_retrieve", node_analyze_and_retrieve)
    graph.add_node("expand_v2", node_expand_v2)
    graph.add_node("build_brief", node_build_brief)

    graph.add_edge(START, "build_v1")
    graph.add_edge("build_v1", "analyze_and_retrieve")
    graph.add_conditional_edges(
        "analyze_and_retrieve",
        _should_expand_round2,
        {"expand": "expand_v2", "finalize": "build_brief"},
    )
    graph.add_edge("expand_v2", "analyze_and_retrieve")
    graph.add_edge("build_brief", END)

    compiled = graph.compile()
    final_state = compiled.invoke({"req": req, "deadline_ts": deadline_ts, "round": 1})
    return final_state["brief"]
