"""Scheduling Proposal Agent orchestrator and signed core-backend callback client."""

from __future__ import annotations

import logging
import os
from collections.abc import Sequence
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, build_opener, urlopen

from ai_runtime.http_security import NoRedirectHandler

_STDLIB_URLOPEN = urlopen

from ai_runtime.scheduling.consolidator import (
    ConsolidationConfig,
    consolidate_scan_batches,
)
from ai_runtime.scheduling.solver import (
    HardGuardrailFn,
    ScoringWeights,
    SlotScorerFn,
    format_utc,
    parse_utc,
    solve_schedule,
)
from ai_runtime.scheduling.synthesizer import (
    SchedulingKnowledgePort,
    SchedulingSynthesizerLLM,
    synthesize_proposal,
)
from contracts.v1.scheduling import (
    ProposalCallbackMode,
    ProposalCallbackStatus,
    ProposalTriggerSource,
    SchedulingProposalCallbackV1,
    SchedulingProposalRequestV1,
    SchedulingScanRequestV1,
)

logger = logging.getLogger(__name__)


def _resolve_callback_token() -> str:
    for env_key in (
        "SCHEDULING_AGENT_CALLBACK_TOKEN",
        "SCHEDULING_AGENT_TOKEN",
        "MONITORING_SRE_AGENT_TOKEN",
    ):
        val = os.environ.get(env_key, "").strip()
        if val:
            return val
    return ""


def run_proposal_request(
    req: SchedulingProposalRequestV1,
    *,
    retriever: SchedulingKnowledgePort | None = None,
    llm: SchedulingSynthesizerLLM | None = None,
    weights: ScoringWeights | None = None,
    extra_scorers: Sequence[SlotScorerFn] = (),
    extra_hard_guardrails: Sequence[HardGuardrailFn] = (),
    now_utc: datetime | None = None,
) -> SchedulingProposalCallbackV1:
    """Execute deterministic solver + grounded synthesizer for an On-Demand/PM-Conflict request."""
    solver_output = solve_schedule(
        target_asset_refs=req.target_asset_refs,
        duration_minutes=req.duration_minutes,
        search_from_utc=parse_utc(req.search_from_utc),
        search_to_utc=parse_utc(req.search_to_utc),
        urgency=req.urgency,
        policy=req.policy,
        graph_snapshot=req.graph_snapshot,
        active_freezes=req.active_change_freezes,
        existing_windows=req.existing_windows,
        dc_timezone=req.dc_timezone,
        weights=weights,
        extra_scorers=extra_scorers,
        extra_hard_guardrails=extra_hard_guardrails,
    )
    synthesis = synthesize_proposal(
        solver_output=solver_output,
        target_asset_refs=req.target_asset_refs,
        urgency=req.urgency,
        dc_timezone=req.dc_timezone,
        context_hint=f"trigger={req.trigger_source.value}",
        retriever=retriever,
        llm=llm,
    )
    ingested_utc = format_utc(now_utc or datetime.now(timezone.utc))
    status = (
        ProposalCallbackStatus.ABSTAINED
        if solver_output.abstained
        else ProposalCallbackStatus.PROPOSED
    )
    return SchedulingProposalCallbackV1(
        schema_version="1.0",
        callback_mode=ProposalCallbackMode.UPDATE_EXISTING,
        proposal_id=req.proposal_id,
        scan_id=None,
        trigger_source=None,
        urgency=None,
        target_asset_refs=None,
        event_time_utc=req.event_time_utc,
        ingested_time_utc=ingested_utc,
        status=status,
        synthesis_mode=synthesis.synthesis_mode,
        fallback_reason_code=synthesis.fallback_reason_code,
        candidate_slots=solver_output.candidate_slots,
        rationale=synthesis.rationale,
        checklist_draft=synthesis.checklist_draft,
        citations=synthesis.citations,
        abstain_reason=solver_output.abstain_reason,
    )


def run_proactive_scan(
    req: SchedulingScanRequestV1,
    *,
    retriever: SchedulingKnowledgePort | None = None,
    llm: SchedulingSynthesizerLLM | None = None,
    weights: ScoringWeights | None = None,
    extra_scorers: Sequence[SlotScorerFn] = (),
    extra_hard_guardrails: Sequence[HardGuardrailFn] = (),
    consolidation_config: ConsolidationConfig | None = None,
    now_utc: datetime | None = None,
) -> list[SchedulingProposalCallbackV1]:
    """Consolidate recurring alerts + upcoming PMs and emit batch proposal callbacks."""
    batches = consolidate_scan_batches(req, config=consolidation_config)
    if not batches:
        return []

    search_from = parse_utc(req.search_from_utc)
    search_to = parse_utc(req.search_to_utc)
    ingested_utc = format_utc(now_utc or datetime.now(timezone.utc))
    results: list[SchedulingProposalCallbackV1] = []

    for batch in batches:
        solver_output = solve_schedule(
            target_asset_refs=batch.target_asset_refs,
            duration_minutes=batch.duration_minutes,
            search_from_utc=search_from,
            search_to_utc=search_to,
            urgency=batch.urgency,
            policy=req.policy,
            graph_snapshot=req.graph_snapshot,
            active_freezes=req.active_change_freezes,
            existing_windows=req.existing_windows,
            dc_timezone=req.dc_timezone,
            batch_consolidated_ids=batch.batch_consolidated_ids,
            weights=weights,
            extra_scorers=extra_scorers,
            extra_hard_guardrails=extra_hard_guardrails,
        )
        synthesis = synthesize_proposal(
            solver_output=solver_output,
            target_asset_refs=batch.target_asset_refs,
            urgency=batch.urgency,
            dc_timezone=req.dc_timezone,
            context_hint=batch.summary_context,
            retriever=retriever,
            llm=llm,
        )
        status = (
            ProposalCallbackStatus.ABSTAINED
            if solver_output.abstained
            else ProposalCallbackStatus.PROPOSED
        )
        results.append(
            SchedulingProposalCallbackV1(
                schema_version="1.0",
                callback_mode=ProposalCallbackMode.CREATE_FROM_SCAN,
                proposal_id=batch.proposal_id,
                scan_id=req.scan_id,
                trigger_source=ProposalTriggerSource.PROACTIVE_SCAN,
                urgency=batch.urgency,
                target_asset_refs=batch.target_asset_refs,
                event_time_utc=req.event_time_utc,
                ingested_time_utc=ingested_utc,
                status=status,
                synthesis_mode=synthesis.synthesis_mode,
                fallback_reason_code=synthesis.fallback_reason_code,
                candidate_slots=solver_output.candidate_slots,
                rationale=synthesis.rationale,
                checklist_draft=synthesis.checklist_draft,
                citations=synthesis.citations,
                abstain_reason=solver_output.abstain_reason,
            )
        )
    return results


def post_scheduling_callback(
    url: str,
    payload: SchedulingProposalCallbackV1,
    *,
    idempotency_key: str,
    timeout_s: float = 15.0,
) -> None:
    """Deliver signed callback payload to core-backend with 1 transient retry."""
    headers = {
        "Content-Type": "application/json",
        "Idempotency-Key": idempotency_key,
    }
    token = _resolve_callback_token()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    body = payload.model_dump_json().encode("utf-8")
    opener = build_opener(NoRedirectHandler())

    for attempt in (1, 2):
        cb_req = Request(url, data=body, headers=headers, method="POST")
        try:
            open_fn = opener.open if urlopen is _STDLIB_URLOPEN else urlopen
            with open_fn(cb_req, timeout=timeout_s) as resp:  # noqa: S310
                logger.info(
                    "Scheduling callback delivered proposal=%s status=%s",
                    payload.proposal_id,
                    resp.status,
                )
                return
        except HTTPError as exc:
            detail = exc.read(300).decode("utf-8", errors="replace")
            exc.close()
            if exc.code >= 500 and attempt == 1:
                logger.warning(
                    "Scheduling callback transient HTTP %s for %s; retrying",
                    exc.code,
                    payload.proposal_id,
                )
                continue
            logger.warning(
                "Scheduling callback rejected proposal=%s status=%s detail=%s",
                payload.proposal_id,
                exc.code,
                detail,
            )
            return
        except URLError as exc:
            if attempt == 1:
                logger.warning(
                    "Scheduling callback network error for %s (%s); retrying",
                    payload.proposal_id,
                    exc.reason,
                )
                continue
            logger.warning(
                "Scheduling callback failed proposal=%s reason=%s",
                payload.proposal_id,
                exc.reason,
            )
            return
