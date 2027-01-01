"""FastAPI factory for AR-IMMS read-only AI Runtime (:8090).

Kept strictly free of ``storage.store`` imports so ``import-linter`` enforces
the read-only AI boundary. For full LGTM + MinIO/R2 snapshot serving and the
background NATS feedback flywheel worker, launch via ``snapshot_builder.server:app``.
"""

from __future__ import annotations

import hmac
import json
import logging
import math
import os
import queue
import re
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import AbstractAsyncContextManager
from datetime import datetime, timezone
from typing import Any, Literal
from urllib.error import HTTPError, URLError
from urllib.request import Request, build_opener, urlopen

_STDLIB_URLOPEN = urlopen

from fastapi import BackgroundTasks, FastAPI, Header, HTTPException, Query, Response
from fastapi.responses import StreamingResponse

from ai_runtime.harness import (
    CoreBackendReadOnlyClient,
    SreAgentHarness,
    ToolRegistry,
    build_default_sre_tool_registry,
)
from ai_runtime.http_security import (
    NoRedirectHandler as _NoRedirectHandler,
    normalized_origin_and_path as _normalized_origin_and_path,
    validate_callback_url,
)
from ai_runtime.llm import create_llm_client_from_env
from ai_runtime.orchestrator import run_investigation
from ai_runtime.scheduling import SchedulingSynthesizerLLM, create_scheduling_router
from ai_runtime.web_search import (
    WebSearchProviderPort,
    create_web_search_provider_from_env,
)
from contracts.v1 import (
    ChatRequestV1,
    ChatResponseV1,
    DriftStorePort,
    HarnessEventV1,
    IncidentBriefV1,
    InvestigationJobStorePort,
    InvestigationJobV1,
    InvestigationRequestV1,
    LLMClientPort,
    SnapshotProviderPort,
)
from knowledge.embedder import create_embedder_from_env
from knowledge.feedback_consumer import render_prometheus_drift_metrics
from knowledge.retriever import KnowledgeRetriever

logger = logging.getLogger(__name__)


def _verify_dispatch_token(authorization: str | None) -> None:
    expected = os.environ.get("SRE_AGENT_DISPATCH_TOKEN", "").strip()
    if not expected:
        allow_dev = os.environ.get("SRE_AGENT_ALLOW_UNAUTHENTICATED_DEV", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }
        if allow_dev:
            logger.warning("Dispatch auth bypassed via SRE_AGENT_ALLOW_UNAUTHENTICATED_DEV")
            return
        raise HTTPException(
            status_code=503,
            detail="Dispatch authentication token not configured (fail-closed)",
        )
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer dispatch token")
    provided = authorization.split(" ", 1)[1].strip()
    if not provided or not hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8")):
        raise HTTPException(status_code=401, detail="Invalid bearer dispatch token")


def _validate_callback_url(url: str) -> str:
    try:
        return validate_callback_url(url)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None


def _resolve_callback_url(req: InvestigationRequestV1) -> str | None:
    if req.callback_url and req.callback_url.strip():
        return req.callback_url.strip()
    base = os.environ.get("CORE_CALLBACK_BASE_URL", "").strip()
    if base and req.investigation_id:
        return f"{base.rstrip('/')}/api/v1/incidents/{req.incident_id}/investigations"
    return None


_DIAGNOSTIC_PHRASE_RE = re.compile(
    r"\b(?:packet\s+drops?|oom\s+kills?|connection\s+resets?|recent\s+reboots?|"
    r"restart\s+counts?|lock\s+contention|maintenance\s+windows?)\b",
    re.IGNORECASE,
)
_HIGH_RISK_STEP_RE = re.compile(
    r"\b(?:reboot|power\s+cycle|power[\s-]?off|poweroff|shut\s*down|failover|"
    r"drain|evacuate|isolate|kill|terminate|delete|drop|reset|reimage|"
    r"replace\s+hardware|disconnect|cut\s+power)\b",
    re.IGNORECASE,
)
_MEDIUM_RISK_STEP_RE = re.compile(
    r"\b(?:restart|reload|roll\s*back|scale|throttle|cordon|quarantine|lock|"
    r"maintenance|patch|upgrade|modify|update\s+config|clear\s+cache|flush|rotate)\b",
    re.IGNORECASE,
)


def _safe_nonneg_int(value: Any) -> int:
    if value is None or isinstance(value, bool):
        return 0
    try:
        num = float(value)
    except (TypeError, ValueError, OverflowError):
        return 0
    if not math.isfinite(num):
        return 0
    return max(0, int(num))


def _classify_checklist_step_risk(step_text: str) -> Literal["LOW", "MEDIUM", "HIGH"]:
    """Conservatively classify remediation step risk from action keywords."""
    scrubbed = _DIAGNOSTIC_PHRASE_RE.sub(" ", step_text)
    if _HIGH_RISK_STEP_RE.search(scrubbed):
        return "HIGH"
    if _MEDIUM_RISK_STEP_RE.search(scrubbed):
        return "MEDIUM"
    return "LOW"


def _normalize_observation(value: float | str | None) -> float | str | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        num = float(value)
        return num if math.isfinite(num) else None
    text = str(value).strip()
    return text[:256] if text else None


def to_core_investigation_callback(
    req: InvestigationRequestV1,
    brief: IncidentBriefV1,
    *,
    model: str,
    wall_clock_ms: int,
) -> dict[str, Any]:
    """Translate ``IncidentBriefV1`` into ``core-backend`` ``submitInvestigationSchema`` payload."""
    default_refs = [r.query_ref for r in brief.evidence_refs[:3]]
    hypotheses = [
        {
            "root_asset_ref": str(h.get("root_asset_ref") or req.asset_ref or "unknown"),
            "confidence": float(min(1.0, max(0.0, float(h.get("confidence", 0.0))))),
            "summary": str(h.get("summary") or brief.summary)[:4000],
            "evidence_refs": [
                str(e)[:512]
                for e in (h.get("evidence_refs") or default_refs)
                if str(e).strip()
            ],
        }
        for h in brief.hypotheses
    ]

    raw_staleness = brief.ext.get("staleness_s")
    staleness_map = raw_staleness if isinstance(raw_staleness, dict) else {}
    missing_data: list[dict[str, Any]] = []
    for item in brief.missing_data:
        raw = str(item).strip()
        if not raw:
            continue
        if ":" in raw:
            asset_ref, signal = raw.rsplit(":", 1)
        else:
            asset_ref, signal = (req.asset_ref or "incident"), raw
        lag_val = staleness_map.get(raw)
        is_stale = (
            isinstance(lag_val, (int, float))
            and not isinstance(lag_val, bool)
            and math.isfinite(float(lag_val))
            and float(lag_val) >= 0.0
        )
        missing_data.append(
            {
                "asset_ref": asset_ref[:256] or "incident",
                "signal": signal[:200] or "unknown",
                "status": "stale" if is_stale else "missing_data",
                "staleness_s": max(0.0, float(lag_val)) if is_stale else None,
            }
        )

    first_runbook = next(
        (str(c.get("doc_id"))[:512] for c in brief.citations if c.get("doc_id")),
        None,
    )
    checklist_draft = [
        {
            "step_id": f"step-{idx + 1}",
            "title": (step_title := str(step).strip()[:500]),
            "runbook_ref": first_runbook,
            "risk": _classify_checklist_step_risk(step_title),
        }
        for idx, step in enumerate(brief.checklist)
        if str(step).strip()
    ]

    graph_version = req.graph_version or (
        str(req.topology.get("graph_version")) if req.topology.get("graph_version") else None
    )
    onset_at = min((f.onset_at for f in brief.timeline if f.onset_at), default=None)
    timeline = [
        {
            "asset_ref": f.asset_ref[:256],
            "signal_type": f.signal_type,
            "signal_name": f.signal_name[:200],
            "onset_at": f.onset_at,
            "score": float(f.score),
            "deviation": f.deviation[:500],
            "observed": _normalize_observation(f.observed),
            "baseline": _normalize_observation(f.baseline),
        }
        for f in brief.timeline[:50]
    ]
    citations = [
        {
            "doc_id": str(c.get("doc_id") or "")[:256],
            "title": str(c.get("title") or "")[:300] or None,
            "source_uri": str(c.get("source_uri") or "")[:512] or None,
            "score": float(c["score"]) if c.get("score") is not None else None,
        }
        for c in brief.citations[:20]
        if str(c.get("doc_id") or "").strip()
    ]
    raw_usage = brief.ext.get("llm_usage")
    llm_usage = raw_usage if isinstance(raw_usage, dict) else {}
    prompt_tokens = _safe_nonneg_int(llm_usage.get("prompt_tokens"))
    completion_tokens = _safe_nonneg_int(llm_usage.get("completion_tokens"))

    return {
        "investigation_id": req.investigation_id or f"inv-{req.incident_id}",
        "model": model[:200],
        "graph_version": graph_version[:128] if graph_version else None,
        "status": brief.status,
        "snapshot_id": brief.snapshot_id[:200] if brief.snapshot_id else None,
        "onset_at": onset_at,
        "timeline": timeline,
        "rag_abstained": bool(brief.rag_abstained),
        "abstain_reason": brief.abstain_reason[:500] if brief.abstain_reason else None,
        "citations": citations,
        "summary": brief.summary[:4000] if brief.summary else None,
        "worklog_draft": brief.worklog_draft[:8000] if brief.worklog_draft else None,
        "release_id": brief.release_id[:200] if brief.release_id else None,
        "hypotheses": hypotheses,
        "missing_data": missing_data,
        "checklist_draft": checklist_draft,
        "cost": {
            "tool_calls": max(1, len(brief.evidence_refs)),
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "wall_clock_ms": max(0, int(wall_clock_ms)),
        },
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


_RETRYABLE_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})


def _resolve_failure_callback_url(callback_url: str | None, investigation_id: str | None) -> str | None:
    if not callback_url or not investigation_id:
        return None
    return f"{callback_url.rstrip('/')}/{investigation_id}/fail"


def _post_json_with_retry(
    url: str,
    payload: dict[str, Any],
    *,
    max_attempts: int = 4,
    base_delay_s: float = 1.0,
    timeout_s: float = 15.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> tuple[bool, str | None]:
    headers = {"Content-Type": "application/json"}
    token = os.environ.get("MONITORING_SRE_AGENT_TOKEN", "").strip()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    body = json.dumps(payload).encode("utf-8")

    opener = build_opener(_NoRedirectHandler())
    last_error: str | None = None
    for attempt in range(1, max(1, max_attempts) + 1):
        cb_req = Request(url, data=body, headers=headers, method="POST")
        try:
            # Allow monkeypatching module-level urlopen in unit tests while blocking redirects in runtime.
            open_fn = opener.open if urlopen is _STDLIB_URLOPEN else urlopen
            with open_fn(cb_req, timeout=timeout_s) as resp:  # noqa: S310
                logger.info("Callback delivered url=%s status=%s attempt=%d", url, resp.status, attempt)
                return True, None
        except HTTPError as exc:
            detail = exc.read(300).decode("utf-8", errors="replace")
            exc.close()
            last_error = f"HTTP {exc.code}: {detail}"
            if exc.code not in _RETRYABLE_HTTP_STATUSES:
                logger.warning("Callback permanently rejected url=%s status=%s", url, exc.code)
                return False, last_error
            logger.warning(
                "Callback transient HTTP error url=%s status=%s attempt=%d/%d",
                url,
                exc.code,
                attempt,
                max_attempts,
            )
        except (URLError, TimeoutError, OSError) as exc:
            last_error = f"{type(exc).__name__}: {getattr(exc, 'reason', exc)}"
            logger.warning(
                "Callback network error url=%s attempt=%d/%d error=%s",
                url,
                attempt,
                max_attempts,
                last_error,
            )
        if attempt < max_attempts:
            sleep_fn(base_delay_s * (2 ** (attempt - 1)))
    return False, last_error


def _post_callback(
    url: str,
    payload: dict[str, Any],
    *,
    max_attempts: int = 4,
    base_delay_s: float = 1.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> bool:
    ok, _ = _post_json_with_retry(
        url,
        payload,
        max_attempts=max_attempts,
        base_delay_s=base_delay_s,
        sleep_fn=sleep_fn,
    )
    return ok


def _post_failure_callback(
    url: str,
    *,
    failure_code: str,
    message: str,
    retryable: bool = False,
    max_attempts: int = 3,
    base_delay_s: float = 0.5,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> bool:
    payload = {
        "failure_code": failure_code[:128],
        "message": message[:1000],
        "retryable": retryable,
        "failed_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    ok, _ = _post_json_with_retry(
        url,
        payload,
        max_attempts=max_attempts,
        base_delay_s=base_delay_s,
        sleep_fn=sleep_fn,
    )
    return ok


def execute_investigation_job(
    job: InvestigationJobV1,
    *,
    job_store: InvestigationJobStorePort,
    snapshot_provider: SnapshotProviderPort | None,
    retriever: KnowledgeRetriever | None,
    llm: LLMClientPort | None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> None:
    """Run a claimed durable job, retrying callback delivery and reporting failures early."""
    req = InvestigationRequestV1.model_validate(job.request_payload)
    callback_url = job.callback_url
    fail_url = _resolve_failure_callback_url(callback_url, req.investigation_id)

    try:
        if job.status == "CALLBACK_PENDING" and job.callback_payload is not None:
            payload = job.callback_payload
        else:
            brief, used_model, elapsed_ms = _execute_and_build(
                req,
                snapshot_provider=snapshot_provider,
                retriever=retriever,
                llm=llm,
            )
            payload = to_core_investigation_callback(
                req, brief, model=used_model, wall_clock_ms=elapsed_ms
            )
            job_store.mark_callback_pending(
                job.job_id,
                payload,
                expected_attempts=job.attempts,
            )

        if callback_url:
            delivered = _post_callback(callback_url, payload, sleep_fn=sleep_fn)
            if not delivered:
                err = "Callback delivery exhausted retries"
                if fail_url:
                    _post_failure_callback(
                        fail_url,
                        failure_code="CALLBACK_DELIVERY_FAILED",
                        message=err,
                        retryable=True,
                        sleep_fn=sleep_fn,
                    )
                job_store.mark_failed(
                    job.job_id,
                    err,
                    requeue=False,
                    expected_attempts=job.attempts,
                )
                return

        job_store.mark_completed(job.job_id, expected_attempts=job.attempts)
    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}"
        logger.exception(
            "Background investigation failed incident=%s investigation=%s",
            req.incident_id,
            req.investigation_id,
        )
        if fail_url:
            _post_failure_callback(
                fail_url,
                failure_code="AGENT_EXECUTION_ERROR",
                message=err,
                retryable=False,
                sleep_fn=sleep_fn,
            )
        job_store.mark_failed(
            job.job_id,
            err,
            requeue=False,
            expected_attempts=job.attempts,
        )


def _execute_and_build(
    req: InvestigationRequestV1,
    *,
    snapshot_provider: SnapshotProviderPort | None,
    retriever: KnowledgeRetriever | None,
    llm: LLMClientPort | None,
) -> tuple[IncidentBriefV1, str, int]:
    active_retriever = retriever or KnowledgeRetriever(
        qdrant_url=os.environ.get("QDRANT_URL", "http://127.0.0.1:6333"),
        embedder=create_embedder_from_env(),
    )
    active_llm = llm if llm is not None else create_llm_client_from_env()

    t0 = time.monotonic()
    brief = run_investigation(
        req,
        snapshot_provider=snapshot_provider,
        retriever=active_retriever,
        llm=active_llm,
        release_id=os.environ.get("ARIMMS_RELEASE_ID") or None,
    )
    elapsed_ms = int((time.monotonic() - t0) * 1000)
    used_model = (
        f"{active_llm.provider_name}/{active_llm.model_name}"
        if brief.status == "ok" and active_llm is not None
        else "arimms-dp-deterministic"
    )
    return brief, used_model, elapsed_ms


def create_app(
    *,
    snapshot_provider: SnapshotProviderPort | None = None,
    retriever: KnowledgeRetriever | None = None,
    llm: LLMClientPort | None = None,
    scheduling_llm: SchedulingSynthesizerLLM | None = None,
    job_store: InvestigationJobStorePort | None = None,
    tool_registry: ToolRegistry | None = None,
    drift_store: DriftStorePort | None = None,
    core_client: CoreBackendReadOnlyClient | None = None,
    web_search_provider: WebSearchProviderPort | None = None,
    lifespan: Callable[[FastAPI], AbstractAsyncContextManager[None]] | None = None,
) -> FastAPI:
    """Create a FastAPI instance with optional injected dependencies and lifespan."""
    service = FastAPI(title="AR-IMMS AI Runtime", version="0.2.0", lifespan=lifespan)
    service.include_router(
        create_scheduling_router(retriever=retriever, llm=scheduling_llm)
    )

    def _resolve_retriever() -> KnowledgeRetriever:
        return retriever or KnowledgeRetriever(
            qdrant_url=os.environ.get("QDRANT_URL", "http://127.0.0.1:6333"),
            embedder=create_embedder_from_env(),
        )

    def _resolve_tool_registry() -> ToolRegistry:
        if tool_registry is not None:
            return tool_registry
        active_core = core_client
        if active_core is None:
            base = (
                os.environ.get("CORE_BACKEND_URL", "").strip()
                or os.environ.get("CORE_CALLBACK_BASE_URL", "").strip()
            )
            if base:
                active_core = CoreBackendReadOnlyClient(base)
        active_web_search = (
            web_search_provider
            if web_search_provider is not None
            else create_web_search_provider_from_env()
        )
        return build_default_sre_tool_registry(
            core_client=active_core,
            retriever=_resolve_retriever(),
            web_search_provider=active_web_search,
        )

    @service.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok", "service": "ai-runtime"}

    @service.get("/metrics")
    def metrics() -> Response:
        snapshot = drift_store.snapshot() if drift_store is not None else {}
        return Response(
            content=render_prometheus_drift_metrics(snapshot),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    @service.get("/v1/investigations/{investigation_id}/status")
    def get_investigation_status(
        investigation_id: str,
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _verify_dispatch_token(authorization)
        if job_store is None:
            raise HTTPException(status_code=404, detail="Job store not configured")
        job = job_store.get(investigation_id)
        if job is None:
            raise HTTPException(status_code=404, detail="Investigation job not found")
        return job.model_dump()

    @service.post("/v1/investigations")
    def investigate(
        req: InvestigationRequestV1,
        background_tasks: BackgroundTasks,
        response: Response,
        authorization: str | None = Header(default=None),
        sync: bool = Query(default=False),
    ) -> dict[str, Any] | IncidentBriefV1:
        _verify_dispatch_token(authorization)
        callback_url = _resolve_callback_url(req)
        if callback_url:
            callback_url = _validate_callback_url(callback_url)
        inv_id = req.investigation_id or f"inv-{req.incident_id}"

        if callback_url and not sync:
            if job_store is not None:
                now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                job = job_store.enqueue(
                    InvestigationJobV1(
                        job_id=inv_id,
                        incident_id=req.incident_id,
                        status="QUEUED",
                        request_payload=req.model_dump(),
                        callback_url=callback_url,
                        created_at=now_iso,
                        updated_at=now_iso,
                    )
                )

                def _run_durable() -> None:
                    claimed = job_store.claim_by_id(job.job_id, "http-worker")
                    if claimed is None:
                        return
                    execute_investigation_job(
                        claimed,
                        job_store=job_store,
                        snapshot_provider=snapshot_provider,
                        retriever=retriever,
                        llm=llm,
                    )

                background_tasks.add_task(_run_durable)
            else:
                def _run_bg() -> None:
                    fail_url = _resolve_failure_callback_url(callback_url, req.investigation_id)
                    try:
                        brief, used_model, elapsed_ms = _execute_and_build(
                            req,
                            snapshot_provider=snapshot_provider,
                            retriever=retriever,
                            llm=llm,
                        )
                        payload = to_core_investigation_callback(
                            req, brief, model=used_model, wall_clock_ms=elapsed_ms
                        )
                        delivered = _post_callback(callback_url, payload)
                        if not delivered and fail_url:
                            _post_failure_callback(
                                fail_url,
                                failure_code="CALLBACK_DELIVERY_FAILED",
                                message="Callback delivery exhausted retries",
                                retryable=True,
                            )
                    except Exception as exc:
                        logger.exception(
                            "Background investigation failed incident=%s investigation=%s",
                            req.incident_id,
                            req.investigation_id,
                        )
                        if fail_url:
                            _post_failure_callback(
                                fail_url,
                                failure_code="AGENT_EXECUTION_ERROR",
                                message=f"{type(exc).__name__}: {exc}",
                                retryable=False,
                            )

                background_tasks.add_task(_run_bg)

            response.status_code = 202
            return {
                "accepted": True,
                "incident_id": req.incident_id,
                "investigation_id": req.investigation_id,
            }

        brief, used_model, elapsed_ms = _execute_and_build(
            req,
            snapshot_provider=snapshot_provider,
            retriever=retriever,
            llm=llm,
        )
        if callback_url:
            payload = to_core_investigation_callback(
                req, brief, model=used_model, wall_clock_ms=elapsed_ms
            )
            _post_callback(callback_url, payload)
        return brief

    @service.post("/v1/chat")
    def chat(
        req: ChatRequestV1,
        background_tasks: BackgroundTasks,
        response: Response,
        authorization: str | None = Header(default=None),
        sync: bool = Query(default=False),
    ) -> dict[str, Any] | ChatResponseV1:
        _verify_dispatch_token(authorization)
        active_llm = llm if llm is not None else create_llm_client_from_env()
        harness = SreAgentHarness(_resolve_tool_registry(), llm=active_llm)
        callback_url = (req.event_callback_url or "").strip() or None
        if callback_url:
            callback_url = _validate_callback_url(callback_url)

        if callback_url and not sync:
            def _emit_cb(ev: HarnessEventV1) -> None:
                if ev.event in {"answer.delta", "thinking.delta"}:
                    return
                _post_json_with_retry(
                    callback_url,
                    {
                        "event": ev.event,
                        "summary": ev.summary,
                        "payload": ev.payload,
                        "timestamp": ev.timestamp,
                    },
                    max_attempts=2,
                    base_delay_s=0.3,
                )

            def _run_chat_bg() -> None:
                try:
                    chat_resp = harness.run_chat(req, on_event=_emit_cb)
                    _post_json_with_retry(
                        callback_url,
                        {
                            "event": "answer.final",
                            "summary": "Hoàn tất trả lời.",
                            "payload": chat_resp.model_dump(),
                            "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        },
                        max_attempts=4,
                        base_delay_s=1.0,
                    )
                except Exception as exc:
                    logger.exception("Background chat failed run_id=%s", req.run_id)
                    _post_json_with_retry(
                        callback_url,
                        {
                            "event": "run.failed",
                            "summary": f"Lỗi xử lý yêu cầu: {type(exc).__name__}",
                            "payload": {"error": f"{type(exc).__name__}: {exc}"},
                            "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        },
                        max_attempts=3,
                        base_delay_s=0.5,
                    )

            background_tasks.add_task(_run_chat_bg)
            response.status_code = 202
            return {
                "accepted": True,
                "run_id": req.run_id,
                "session_id": req.session_id,
            }

        return harness.run_chat(req)

    @service.post("/v1/chat/stream")
    def chat_stream(
        req: ChatRequestV1,
        authorization: str | None = Header(default=None),
    ) -> StreamingResponse:
        _verify_dispatch_token(authorization)
        active_llm = llm if llm is not None else create_llm_client_from_env()
        harness = SreAgentHarness(_resolve_tool_registry(), llm=active_llm)
        q: queue.Queue[str | None] = queue.Queue()
        cancel_event = threading.Event()

        def _format_sse(event_name: str, data: dict[str, Any]) -> str:
            return f"event: {event_name}\ndata: {json.dumps(data, ensure_ascii=False, default=str)}\n\n"

        def _on_event(ev: HarnessEventV1) -> None:
            if cancel_event.is_set():
                return
            q.put(
                _format_sse(
                    ev.event,
                    {
                        "event": ev.event,
                        "summary": ev.summary,
                        "payload": ev.payload,
                        "timestamp": ev.timestamp,
                    },
                )
            )

        def _worker() -> None:
            try:
                chat_resp = harness.run_chat(req, on_event=_on_event, cancel_event=cancel_event)
                if not cancel_event.is_set():
                    q.put(
                        _format_sse(
                            "answer.final",
                            {
                                "event": "answer.final",
                                "summary": "Hoàn tất trả lời.",
                                "payload": chat_resp.model_dump(),
                                "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                            },
                        )
                    )
            except Exception as exc:
                logger.exception("Streaming chat failed run_id=%s", req.run_id)
                if not cancel_event.is_set():
                    q.put(
                        _format_sse(
                            "run.failed",
                            {
                                "event": "run.failed",
                                "summary": f"Lỗi xử lý yêu cầu: {type(exc).__name__}",
                                "payload": {"error": f"{type(exc).__name__}: {exc}"},
                                "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                            },
                        )
                    )
            finally:
                q.put(None)

        thread = threading.Thread(target=_worker, name=f"chat-stream-{req.run_id}", daemon=True)
        thread.start()

        def _iter_sse() -> Iterator[str]:
            try:
                while True:
                    try:
                        frame = q.get(timeout=15.0)
                    except queue.Empty:
                        yield ": keepalive\n\n"
                        continue
                    if frame is None:
                        break
                    yield frame
            finally:
                cancel_event.set()

        return StreamingResponse(
            _iter_sse(),
            media_type="text/event-stream; charset=utf-8",
            headers={
                "Cache-Control": "no-cache, no-transform",
                "X-Accel-Buffering": "no",
            },
        )

    return service


app = create_app()
