"""Block 1: LangGraph Orchestrator with adaptive budget and explicit stop policy."""

from __future__ import annotations

import time
from typing import Any, Literal, TypedDict

from langgraph.graph import END, START, StateGraph

from ai_runtime.brief_builder import build_incident_brief
from ai_runtime.investigation_agent import gather_evidence_from_snapshot
from ai_runtime.rag_agent import retrieve_guidance
from contracts.v1 import (
    EvidenceBundleV1,
    EvidenceRequestV1,
    IncidentBriefV1,
    IncidentSnapshotV1,
    InvestigationBudgetV1,
    InvestigationRequestV1,
    KnowledgeAnswerV1,
    LLMClientPort,
    SnapshotDataV1,
    SnapshotProviderPort,
    StopDecisionV1,
)
from knowledge.retriever import KnowledgeRetriever

# Default round cap retained as a named constant for callers/tests.
MAX_ROUNDS = 2
DEADLINE_SECONDS = 90


class _InvestigationState(TypedDict, total=False):
    req: InvestigationRequestV1
    round: int
    start_ts: float
    deadline_ts: float
    tool_calls_used: int
    tokens_used: int
    prev_findings_count: int
    prev_citations_count: int
    stop_decision: StopDecisionV1
    snapshot: IncidentSnapshotV1
    snapshot_data: SnapshotDataV1
    evidence: EvidenceBundleV1
    knowledge: KnowledgeAnswerV1
    evidence_request: EvidenceRequestV1 | None
    brief: IncidentBriefV1


def _corroborated_signals(
    evidence: EvidenceBundleV1 | None,
    knowledge: KnowledgeAnswerV1 | None,
) -> list[str]:
    signals: set[str] = set()
    if evidence is not None:
        for finding in evidence.findings:
            signals.add(finding.signal_type)
    if knowledge is not None and not knowledge.abstained and knowledge.citations:
        signals.add("knowledge")
    return sorted(signals)


def _top_confidence(evidence: EvidenceBundleV1 | None) -> float:
    if evidence is None or not evidence.rca_hypotheses:
        return 0.0
    try:
        return max(0.0, min(1.0, float(evidence.rca_hypotheses[0].get("confidence", 0.0))))
    except (TypeError, ValueError):
        return 0.0


def evaluate_stop_condition(
    state: _InvestigationState,
    budget: InvestigationBudgetV1,
    *,
    now_ts: float | None = None,
) -> StopDecisionV1:
    """Evaluate whether the investigation loop should stop or gather deeper evidence."""
    current_ts = time.monotonic() if now_ts is None else now_ts
    start_ts = state.get("start_ts", current_ts)
    elapsed_ms = max(0, int((current_ts - start_ts) * 1000))
    rounds_used = int(state.get("round", 1))
    tool_calls_used = int(state.get("tool_calls_used", 0))
    tokens_used = int(state.get("tokens_used", 0))
    evidence = state.get("evidence")
    knowledge = state.get("knowledge")
    snapshot = state.get("snapshot")
    confidence = _top_confidence(evidence)
    signals = _corroborated_signals(evidence, knowledge)

    def _verdict(should_stop: bool, reason: Any) -> StopDecisionV1:
        return StopDecisionV1(
            should_stop=should_stop,
            reason=reason,
            current_confidence=confidence,
            corroborated_signal_types=signals,
            rounds_used=rounds_used,
            tool_calls_used=tool_calls_used,
            tokens_used=tokens_used,
            elapsed_ms=elapsed_ms,
        )

    if current_ts >= state.get("deadline_ts", float("inf")):
        return _verdict(True, "DEADLINE_EXCEEDED")
    if tokens_used >= budget.max_total_tokens:
        return _verdict(True, "BUDGET_MAX_TOKENS")
    if tool_calls_used >= budget.max_tool_calls:
        return _verdict(True, "BUDGET_MAX_TOOL_CALLS")
    if evidence is None or snapshot is None:
        return _verdict(True, "NO_NEW_INFORMATION")

    has_baseline_gap = "macro_baseline_fallback" in evidence.missing_data or any(
        "metrics_meso" in m for m in snapshot.missing_sources
    )
    if (
        confidence >= budget.min_confidence_to_stop
        and len(signals) >= budget.min_corroborated_signals
        and not has_baseline_gap
    ):
        return _verdict(True, "SUFFICIENT_EVIDENCE")

    if rounds_used >= budget.max_rounds:
        return _verdict(True, "BUDGET_MAX_ROUNDS")

    if rounds_used > 1:
        cur_findings = len(evidence.findings)
        cur_citations = len(knowledge.citations) if knowledge is not None else 0
        if cur_findings <= state.get("prev_findings_count", 0) and cur_citations <= state.get(
            "prev_citations_count", 0
        ):
            return _verdict(True, "NO_NEW_INFORMATION")

    return _verdict(False, "MODEL_CONCLUDED")


def run_investigation(
    req: InvestigationRequestV1,
    *,
    snapshot_provider: SnapshotProviderPort | None = None,
    retriever: KnowledgeRetriever | None = None,
    llm: LLMClientPort | None = None,
    release_id: str | None = None,
    deadline_seconds: int | None = None,
    budget: InvestigationBudgetV1 | None = None,
) -> IncidentBriefV1:
    """Execute the LangGraph investigation workflow with adaptive stop policy."""
    active_budget = budget or InvestigationBudgetV1(
        max_rounds=MAX_ROUNDS,
        deadline_seconds=DEADLINE_SECONDS if deadline_seconds is None else max(1, deadline_seconds),
    )
    if budget is not None and deadline_seconds is not None:
        active_budget = active_budget.model_copy(update={"deadline_seconds": max(1, deadline_seconds)})

    start_ts = time.monotonic()
    deadline_ts = start_ts + active_budget.deadline_seconds

    def node_build_v1(state: _InvestigationState) -> dict[str, Any]:
        if snapshot_provider is None:
            empty_bundle = EvidenceBundleV1(incident_id=state["req"].incident_id)
            return {
                "round": 1,
                "tool_calls_used": 1,
                "evidence": empty_bundle,
                "knowledge": KnowledgeAnswerV1(
                    abstained=True,
                    abstain_reason="SnapshotProvider not configured.",
                ),
            }
        snap, data = snapshot_provider.build_v1(state["req"])
        return {
            "round": 1,
            "tool_calls_used": state.get("tool_calls_used", 0) + 1,
            "snapshot": snap,
            "snapshot_data": data,
        }

    def node_analyze_and_retrieve(state: _InvestigationState) -> dict[str, Any]:
        if "snapshot" not in state or "snapshot_data" not in state:
            decision = evaluate_stop_condition(state, active_budget)
            return {"stop_decision": decision}
        prev_evidence = state.get("evidence")
        prev_knowledge = state.get("knowledge")
        evidence = gather_evidence_from_snapshot(state["snapshot"], state["snapshot_data"])
        knowledge = retrieve_guidance(
            state["req"],
            evidence,
            retriever=retriever,
            snapshot=state["snapshot"],
        )
        updated: _InvestigationState = {
            **state,
            "evidence": evidence,
            "knowledge": knowledge,
            "tool_calls_used": state.get("tool_calls_used", 0) + 2,
            "prev_findings_count": len(prev_evidence.findings) if prev_evidence else 0,
            "prev_citations_count": len(prev_knowledge.citations) if prev_knowledge else 0,
        }
        decision = evaluate_stop_condition(updated, active_budget)
        return {
            "evidence": evidence,
            "knowledge": knowledge,
            "tool_calls_used": updated["tool_calls_used"],
            "prev_findings_count": updated["prev_findings_count"],
            "prev_citations_count": updated["prev_citations_count"],
            "stop_decision": decision,
        }

    def _route_after_analyze(state: _InvestigationState) -> Literal["expand", "finalize"]:
        decision = state.get("stop_decision")
        if decision is None or decision.should_stop:
            return "finalize"
        return "expand"

    def node_expand_v2(state: _InvestigationState) -> dict[str, Any]:
        next_round = min(active_budget.max_rounds, int(state.get("round", 1)) + 1)
        if snapshot_provider is None or "snapshot" not in state:
            return {"round": next_round}
        base = state["snapshot"]
        missing_sigs: list[Literal["metrics", "logs", "traces", "events"]] = ["metrics"]
        if any("logs" in m for m in base.missing_sources):
            missing_sigs.append("logs")
        ev_req = EvidenceRequestV1(
            incident_id=base.incident_id,
            base_snapshot_id=base.snapshot_id,
            round=next_round,
            missing_sources=missing_sigs,
            requested_horizon="6h",
            target_asset_refs=[n.ref for n in base.asset_graph.nodes],
            reason="Round lacked sufficient multi-signal confidence or clean baseline.",
        )
        snap_v2, data_v2 = snapshot_provider.build_v2(base, ev_req)
        return {
            "round": next_round,
            "tool_calls_used": state.get("tool_calls_used", 0) + 1,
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
        usage = brief.ext.get("llm_usage")
        llm_tokens = 0
        if isinstance(usage, dict):
            llm_tokens = int(usage.get("prompt_tokens", 0)) + int(usage.get("completion_tokens", 0))
        decision = state.get("stop_decision")
        if decision is not None:
            decision = decision.model_copy(
                update={
                    "tokens_used": state.get("tokens_used", 0) + llm_tokens,
                    "elapsed_ms": max(0, int((time.monotonic() - start_ts) * 1000)),
                }
            )
            brief.ext["orchestration_trace"] = decision.model_dump()
        return {"brief": brief, "stop_decision": decision} if decision else {"brief": brief}

    graph = StateGraph(_InvestigationState)
    graph.add_node("build_v1", node_build_v1)
    graph.add_node("analyze_and_retrieve", node_analyze_and_retrieve)
    graph.add_node("expand_v2", node_expand_v2)
    graph.add_node("build_brief", node_build_brief)

    graph.add_edge(START, "build_v1")
    graph.add_edge("build_v1", "analyze_and_retrieve")
    graph.add_conditional_edges(
        "analyze_and_retrieve",
        _route_after_analyze,
        {"expand": "expand_v2", "finalize": "build_brief"},
    )
    graph.add_edge("expand_v2", "analyze_and_retrieve")
    graph.add_edge("build_brief", END)

    compiled = graph.compile()
    final_state = compiled.invoke(
        {
            "req": req,
            "start_ts": start_ts,
            "deadline_ts": deadline_ts,
            "round": 1,
            "tool_calls_used": 0,
            "tokens_used": 0,
            "prev_findings_count": 0,
            "prev_citations_count": 0,
        }
    )
    return final_state["brief"]
