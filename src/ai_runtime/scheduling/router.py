"""FastAPI router and standalone factory for the Scheduling Proposal Agent."""

from __future__ import annotations

import hmac
import logging
import os
from datetime import datetime, timezone

from fastapi import APIRouter, BackgroundTasks, FastAPI, Header, HTTPException, Query, Response

from ai_runtime.http_security import validate_callback_url
from ai_runtime.llm import NoopLLMProvider, create_llm_client_from_env
from ai_runtime.scheduling.agent import (
    post_scheduling_callback,
    run_proactive_scan,
    run_proposal_request,
)
from ai_runtime.scheduling.solver import format_utc
from ai_runtime.scheduling.synthesizer import (
    LLMClientSchedulingAdapter,
    SchedulingKnowledgePort,
    SchedulingSynthesizerLLM,
)
from contracts.v1.scheduling import (
    ProposalCallbackMode,
    ProposalCallbackStatus,
    SchedulingAcceptedResponseV1,
    SchedulingProposalCallbackV1,
    SchedulingProposalRequestV1,
    SchedulingScanRequestV1,
    SchedulingScanSyncResponseV1,
    SynthesisMode,
)

logger = logging.getLogger(__name__)


def _verify_scheduling_dispatch_token(authorization: str | None) -> None:
    expected = ""
    for env_key in (
        "SCHEDULING_AGENT_DISPATCH_TOKEN",
        "SCHEDULING_AGENT_TOKEN",
        "SRE_AGENT_DISPATCH_TOKEN",
    ):
        val = os.environ.get(env_key, "").strip()
        if val:
            expected = val
            break

    if not expected:
        allow_dev = os.environ.get("SRE_AGENT_ALLOW_UNAUTHENTICATED_DEV", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }
        if allow_dev:
            logger.warning("Scheduling dispatch auth bypassed via SRE_AGENT_ALLOW_UNAUTHENTICATED_DEV")
            return
        raise HTTPException(
            status_code=503,
            detail="Scheduling dispatch authentication token not configured (fail-closed)",
        )
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer dispatch token")
    provided = authorization.split(" ", 1)[1].strip()
    if not provided or not hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8")):
        raise HTTPException(status_code=401, detail="Invalid bearer dispatch token")


def _resolve_default_llm(llm: SchedulingSynthesizerLLM | None) -> SchedulingSynthesizerLLM | None:
    if llm is not None:
        return llm
    client = create_llm_client_from_env()
    if client is None or isinstance(client, NoopLLMProvider):
        return None
    return LLMClientSchedulingAdapter(client)


def _resolve_default_retriever(
    retriever: SchedulingKnowledgePort | None,
) -> SchedulingKnowledgePort | None:
    if retriever is not None:
        return retriever
    qdrant_url = os.environ.get("QDRANT_URL", "").strip()
    if not qdrant_url:
        return None
    try:
        from knowledge.embedder import create_embedder_from_env
        from knowledge.retriever import KnowledgeRetriever

        return KnowledgeRetriever(qdrant_url=qdrant_url, embedder=create_embedder_from_env())
    except Exception as exc:
        logger.debug("Optional Qdrant retriever unavailable: %s", exc)
        return None


def create_scheduling_router(
    *,
    retriever: SchedulingKnowledgePort | None = None,
    llm: SchedulingSynthesizerLLM | None = None,
) -> APIRouter:
    """Create FastAPI APIRouter exposing `/v1/scheduling/propose` and `/v1/scheduling/scan`."""
    router = APIRouter(tags=["scheduling"])

    @router.post("/v1/scheduling/propose")
    def propose_schedule(
        req: SchedulingProposalRequestV1,
        background_tasks: BackgroundTasks,
        response: Response,
        authorization: str | None = Header(default=None),
        sync: bool = Query(default=False),
    ) -> SchedulingAcceptedResponseV1 | SchedulingProposalCallbackV1:
        _verify_scheduling_dispatch_token(authorization)
        active_retriever = _resolve_default_retriever(retriever)
        active_llm = _resolve_default_llm(llm)
        callback_url = req.callback_url.strip() if req.callback_url else None
        if callback_url:
            try:
                callback_url = validate_callback_url(callback_url)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from None

        if callback_url and not sync:
            def _bg() -> None:
                try:
                    cb = run_proposal_request(
                        req,
                        retriever=active_retriever,
                        llm=active_llm,
                    )
                    post_scheduling_callback(
                        callback_url,
                        cb,
                        idempotency_key=f"prp-cb:{req.proposal_id}",
                    )
                except Exception as exc:
                    logger.exception("Background proposal failed proposal=%s", req.proposal_id)
                    try:
                        failed_cb = SchedulingProposalCallbackV1(
                            schema_version="1.0",
                            callback_mode=ProposalCallbackMode.UPDATE_EXISTING,
                            proposal_id=req.proposal_id,
                            scan_id=None,
                            trigger_source=None,
                            urgency=None,
                            target_asset_refs=None,
                            event_time_utc=req.event_time_utc,
                            ingested_time_utc=format_utc(datetime.now(timezone.utc)),
                            status=ProposalCallbackStatus.FAILED,
                            synthesis_mode=SynthesisMode.DETERMINISTIC_FALLBACK,
                            fallback_reason_code=None,
                            candidate_slots=[],
                            rationale=None,
                            checklist_draft=[],
                            citations=[],
                            abstain_reason=f"Background proposal failed: {type(exc).__name__}",
                        )
                        post_scheduling_callback(
                            callback_url,
                            failed_cb,
                            idempotency_key=f"prp-cb-fail:{req.proposal_id}",
                        )
                    except Exception:
                        logger.exception("Failed to deliver FAILED callback proposal=%s", req.proposal_id)

            background_tasks.add_task(_bg)
            response.status_code = 202
            return SchedulingAcceptedResponseV1(proposal_id=req.proposal_id)

        cb = run_proposal_request(req, retriever=active_retriever, llm=active_llm)
        if callback_url:
            post_scheduling_callback(
                callback_url,
                cb,
                idempotency_key=f"prp-cb:{req.proposal_id}",
            )
        return cb

    @router.post("/v1/scheduling/scan")
    def scan_schedules(
        req: SchedulingScanRequestV1,
        background_tasks: BackgroundTasks,
        response: Response,
        authorization: str | None = Header(default=None),
        sync: bool = Query(default=False),
    ) -> SchedulingAcceptedResponseV1 | SchedulingScanSyncResponseV1:
        _verify_scheduling_dispatch_token(authorization)
        active_retriever = _resolve_default_retriever(retriever)
        active_llm = _resolve_default_llm(llm)
        callback_url = req.callback_url.strip() if req.callback_url else None
        if callback_url:
            try:
                callback_url = validate_callback_url(callback_url)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from None

        if callback_url and not sync:
            def _bg() -> None:
                try:
                    callbacks = run_proactive_scan(
                        req,
                        retriever=active_retriever,
                        llm=active_llm,
                    )
                    for cb in callbacks:
                        post_scheduling_callback(
                            callback_url,
                            cb,
                            idempotency_key=f"scan-cb:{req.scan_id}:{cb.proposal_id}",
                        )
                except Exception:
                    logger.exception("Background proactive scan failed scan=%s", req.scan_id)

            background_tasks.add_task(_bg)
            response.status_code = 202
            return SchedulingAcceptedResponseV1(scan_id=req.scan_id)

        callbacks = run_proactive_scan(req, retriever=active_retriever, llm=active_llm)
        if callback_url:
            for cb in callbacks:
                post_scheduling_callback(
                    callback_url,
                    cb,
                    idempotency_key=f"scan-cb:{req.scan_id}:{cb.proposal_id}",
                )
        return SchedulingScanSyncResponseV1(scan_id=req.scan_id, proposals=callbacks)

    return router


def create_scheduling_app(
    *,
    retriever: SchedulingKnowledgePort | None = None,
    llm: SchedulingSynthesizerLLM | None = None,
) -> FastAPI:
    """Create a standalone FastAPI app for Scheduling Agent (independent of langgraph/qdrant)."""
    service = FastAPI(title="AR-IMMS Scheduling Proposal Agent", version="1.0.0")

    @service.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok", "service": "scheduling-agent"}

    service.include_router(create_scheduling_router(retriever=retriever, llm=llm))
    return service
