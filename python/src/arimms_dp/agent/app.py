from __future__ import annotations

import asyncio
import hmac
import logging
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any

import httpx
import uvicorn
from fastapi import FastAPI, Header, HTTPException, status
from fastapi.responses import JSONResponse

from arimms_dp.agent.config import AgentSettings
from arimms_dp.agent.contracts import InvestigationContext, InvestigationReport
from arimms_dp.agent.llm import LlmPort
from arimms_dp.agent.pipeline import post_investigation_callback, run_investigation

logger = logging.getLogger(__name__)


@dataclass
class InvestigationJobState:
    investigation_id: str
    incident_id: str
    status: str  # ACCEPTED | RUNNING | COMPLETED | FAILED
    report: InvestigationReport | None = None
    error: str | None = None


def _verify_bearer(auth_header: str | None, expected_token: str) -> None:
    if not expected_token:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="SRE_AGENT_DISPATCH_TOKEN is not configured",
        )
    if not auth_header or not auth_header.startswith("Bearer "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing Bearer authorization token",
        )
    provided = auth_header[len("Bearer ") :].strip()
    if not hmac.compare_digest(provided.encode("utf-8"), expected_token.encode("utf-8")):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid SRE_AGENT_DISPATCH_TOKEN",
        )


def create_app(
    settings: AgentSettings | None = None,
    llm_port: LlmPort | None = None,
    obs_transport: httpx.AsyncBaseTransport | None = None,
    callback_transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    cfg = settings or AgentSettings.from_env()
    app = FastAPI(title="AR-IMMS Read-Only AI SRE Agent", version="0.1.0")
    semaphore = asyncio.Semaphore(max(1, cfg.max_concurrency))
    jobs: OrderedDict[str, InvestigationJobState] = OrderedDict()
    tasks: dict[str, asyncio.Task[None]] = {}

    def _remember_job(job: InvestigationJobState) -> None:
        jobs[job.investigation_id] = job
        jobs.move_to_end(job.investigation_id)
        while len(jobs) > 200:
            jobs.popitem(last=False)

    async def _execute_job(job: InvestigationJobState, ctx: InvestigationContext) -> None:
        async with semaphore:
            job.status = "RUNNING"
            try:
                report = await run_investigation(
                    ctx,
                    cfg,
                    llm_port=llm_port,
                    transport=obs_transport,
                )
                job.report = report
                if cfg.monitoring_sre_agent_token:
                    await post_investigation_callback(
                        report,
                        ctx.incident_id,
                        cfg,
                        transport=callback_transport,
                    )
                job.status = "COMPLETED"
            except Exception as exc:
                logger.exception("Investigation %s failed", job.investigation_id)
                job.status = "FAILED"
                job.error = str(exc)[:500]
            finally:
                tasks.pop(job.investigation_id, None)

    @app.get("/healthz")
    async def healthz() -> dict[str, Any]:
        active = sum(1 for j in jobs.values() if j.status in ("ACCEPTED", "RUNNING"))
        model = llm_port.model_name if llm_port else (
            cfg.gemini_model if cfg.llm_provider == "gemini" and cfg.gemini_api_key else "deterministic-baseline-v1"
        )
        return {
            "status": "ok",
            "read_only": True,
            "llm_provider": cfg.llm_provider,
            "model": model,
            "active_jobs": active,
        }

    @app.post("/v1/investigations", status_code=status.HTTP_202_ACCEPTED)
    async def dispatch_investigation(
        ctx: InvestigationContext,
        authorization: str | None = Header(default=None),
    ) -> JSONResponse:
        _verify_bearer(authorization, cfg.sre_agent_dispatch_token)
        existing = jobs.get(ctx.investigation_id)
        if existing is not None:
            return JSONResponse(
                status_code=status.HTTP_202_ACCEPTED,
                content={
                    "investigation_id": existing.investigation_id,
                    "incident_id": existing.incident_id,
                    "status": existing.status,
                    "deduplicated": True,
                },
            )

        job = InvestigationJobState(
            investigation_id=ctx.investigation_id,
            incident_id=ctx.incident_id,
            status="ACCEPTED",
        )
        _remember_job(job)
        tasks[ctx.investigation_id] = asyncio.create_task(_execute_job(job, ctx))
        return JSONResponse(
            status_code=status.HTTP_202_ACCEPTED,
            content={
                "investigation_id": job.investigation_id,
                "incident_id": job.incident_id,
                "status": job.status,
                "deduplicated": False,
            },
        )

    @app.get("/v1/investigations/{investigation_id}")
    async def get_investigation(
        investigation_id: str,
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _verify_bearer(authorization, cfg.sre_agent_dispatch_token)
        job = jobs.get(investigation_id)
        if job is None:
            raise HTTPException(status_code=404, detail="Investigation job not found")
        return {
            "investigation_id": job.investigation_id,
            "incident_id": job.incident_id,
            "status": job.status,
            "error": job.error,
            "report": job.report.model_dump() if job.report else None,
        }

    app.state.tasks = tasks
    return app


def main() -> None:
    settings = AgentSettings.from_env()
    uvicorn.run(
        create_app(settings),
        host=settings.host,
        port=settings.port,
        log_level="info",
    )


if __name__ == "__main__":
    main()
