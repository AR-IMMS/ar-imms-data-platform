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
import re
import time
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from datetime import datetime, timezone
from typing import Any, Literal
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from fastapi import BackgroundTasks, FastAPI, Header, HTTPException, Query, Response

from ai_runtime.llm import BriefSynthesizerLLM, GeminiLLMProvider
from ai_runtime.orchestrator import run_investigation
from contracts.v1 import IncidentBriefV1, InvestigationRequestV1, SnapshotProviderPort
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


def _post_callback(url: str, payload: dict[str, Any]) -> None:
    headers = {"Content-Type": "application/json"}
    token = os.environ.get("MONITORING_SRE_AGENT_TOKEN", "").strip()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    body = json.dumps(payload).encode("utf-8")
    cb_req = Request(url, data=body, headers=headers, method="POST")
    try:
        with urlopen(cb_req, timeout=15.0) as resp:  # noqa: S310
            logger.info("Callback delivered url=%s status=%s", url, resp.status)
    except HTTPError as exc:
        detail = exc.read(300).decode("utf-8", errors="replace")
        logger.warning("Callback rejected url=%s status=%s detail=%s", url, exc.code, detail)
    except URLError as exc:
        logger.warning("Callback failed url=%s reason=%s", url, exc.reason)


def _execute_and_build(
    req: InvestigationRequestV1,
    *,
    snapshot_provider: SnapshotProviderPort | None,
    retriever: KnowledgeRetriever | None,
    llm: BriefSynthesizerLLM | None,
) -> tuple[IncidentBriefV1, str, int]:
    active_retriever = retriever or KnowledgeRetriever(
        qdrant_url=os.environ.get("QDRANT_URL", "http://127.0.0.1:6333")
    )
    active_llm = llm
    llm_model = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash")
    if active_llm is None:
        api_key = os.environ.get("GEMINI_API_KEY", "").strip()
        if api_key:
            active_llm = GeminiLLMProvider(api_key, model=llm_model)

    t0 = time.monotonic()
    brief = run_investigation(
        req,
        snapshot_provider=snapshot_provider,
        retriever=active_retriever,
        llm=active_llm,
        release_id=os.environ.get("ARIMMS_RELEASE_ID") or None,
    )
    elapsed_ms = int((time.monotonic() - t0) * 1000)
    used_model = llm_model if brief.status == "ok" else "arimms-dp-deterministic"
    return brief, used_model, elapsed_ms


def create_app(
    *,
    snapshot_provider: SnapshotProviderPort | None = None,
    retriever: KnowledgeRetriever | None = None,
    llm: BriefSynthesizerLLM | None = None,
    lifespan: Callable[[FastAPI], AbstractAsyncContextManager[None]] | None = None,
) -> FastAPI:
    """Create a FastAPI instance with optional injected dependencies and lifespan."""
    service = FastAPI(title="AR-IMMS AI Runtime", version="0.2.0", lifespan=lifespan)

    @service.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok", "service": "ai-runtime"}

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

        if callback_url and not sync:
            def _run_bg() -> None:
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
                    _post_callback(callback_url, payload)
                except Exception:
                    logger.exception(
                        "Background investigation failed incident=%s investigation=%s",
                        req.incident_id,
                        req.investigation_id,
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

    return service


app = create_app()
