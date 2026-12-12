from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone

import httpx

from arimms_dp.agent.budget import ToolBudget
from arimms_dp.agent.config import AgentSettings
from arimms_dp.agent.contracts import InvestigationCost, InvestigationContext, InvestigationReport
from arimms_dp.agent.http_readonly import ReadOnlyHttpClient
from arimms_dp.agent.llm import DeterministicLlmProvider, GeminiFlashLlmProvider, LlmPort
from arimms_dp.agent.pipeline.checklist import run_checklist_stage
from arimms_dp.agent.pipeline.investigator import run_investigator_stage
from arimms_dp.agent.pipeline.prefetch import run_prefetch_stage
from arimms_dp.agent.schema_validation import validate_investigation_report
from arimms_dp.agent.tools.anomaly import GET_ANOMALY_SCORES_SPEC
from arimms_dp.agent.tools.base import ToolContext, ToolRegistry
from arimms_dp.agent.tools.changes import GET_RECENT_CHANGES_SPEC
from arimms_dp.agent.tools.context_tools import GET_ASSET_GRAPH_SPEC, GET_INCIDENT_SPEC
from arimms_dp.agent.tools.health import GET_ASSET_HEALTH_SPEC
from arimms_dp.agent.tools.logs import QUERY_LOGS_SPEC
from arimms_dp.agent.tools.metrics import QUERY_METRICS_SPEC
from arimms_dp.agent.tools.rca import GET_RCA_RANKING_SPEC
from arimms_dp.agent.tools.runbooks import SEARCH_RUNBOOKS_SPEC
from arimms_dp.agent.tools.similar import GET_SIMILAR_INCIDENTS_SPEC
from arimms_dp.agent.tools.templates import GET_LOG_TEMPLATES_SPEC
from arimms_dp.agent.tools.traces import QUERY_TRACES_SPEC

logger = logging.getLogger(__name__)


def build_default_registry() -> ToolRegistry:
    registry = ToolRegistry()
    for spec in (
        GET_INCIDENT_SPEC,
        GET_ASSET_GRAPH_SPEC,
        GET_ASSET_HEALTH_SPEC,
        QUERY_METRICS_SPEC,
        QUERY_LOGS_SPEC,
        GET_LOG_TEMPLATES_SPEC,
        QUERY_TRACES_SPEC,
        GET_ANOMALY_SCORES_SPEC,
        GET_RCA_RANKING_SPEC,
        GET_RECENT_CHANGES_SPEC,
        SEARCH_RUNBOOKS_SPEC,
        GET_SIMILAR_INCIDENTS_SPEC,
    ):
        registry.register(spec)
    return registry


def build_llm_provider(settings: AgentSettings) -> LlmPort:
    if settings.llm_provider == "gemini" and settings.gemini_api_key:
        return GeminiFlashLlmProvider(
            api_key=settings.gemini_api_key,
            model_name=settings.gemini_model,
        )
    return DeterministicLlmProvider()


async def run_investigation(
    ctx: InvestigationContext,
    settings: AgentSettings,
    llm_port: LlmPort | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    now_epoch=None,
) -> InvestigationReport:
    budget = ToolBudget(
        max_calls=settings.max_tool_calls,
        max_wall_clock_s=float(settings.max_wall_clock_s),
    )
    registry = build_default_registry()
    http_client = ReadOnlyHttpClient(
        allowed_base_urls=[settings.prometheus_url, settings.loki_url, settings.tempo_url],
        transport=transport,
    )
    llm = llm_port or build_llm_provider(settings)

    try:
        tctx = ToolContext(
            investigation_ctx=ctx,
            settings=settings,
            http_client=http_client,
            budget=budget,
            **({"now_epoch": now_epoch} if now_epoch is not None else {}),
        )
        prefetch = await run_prefetch_stage(tctx, registry)
        investigator = await run_investigator_stage(tctx, registry, llm, prefetch, max_stage2_calls=7)
        checklist = await run_checklist_stage(tctx, registry, prefetch, investigator)

        report = InvestigationReport(
            investigation_id=ctx.investigation_id,
            model=investigator.model_used,
            graph_version=ctx.graph_version,
            hypotheses=investigator.hypotheses,
            missing_data=prefetch.missing_data,
            checklist_draft=checklist,
            cost=InvestigationCost(
                tool_calls=min(settings.max_tool_calls, budget.tool_calls),
                prompt_tokens=budget.prompt_tokens,
                completion_tokens=budget.completion_tokens,
                wall_clock_ms=budget.wall_clock_ms(),
            ),
            generated_at=datetime.now(timezone.utc).isoformat(),
        )
        validate_investigation_report(report.model_dump(), settings.schemas_dir)
        return report
    finally:
        await http_client.aclose()


async def post_investigation_callback(
    report: InvestigationReport,
    incident_id: str,
    settings: AgentSettings,
    transport: httpx.AsyncBaseTransport | None = None,
) -> None:
    if not settings.monitoring_sre_agent_token:
        raise RuntimeError("MONITORING_SRE_AGENT_TOKEN is required to post callback to core-backend")

    url = f"{settings.core_callback_base_url}/api/v1/incidents/{incident_id}/investigations"
    headers = {
        "Authorization": f"Bearer {settings.monitoring_sre_agent_token}",
        "Content-Type": "application/json",
    }
    payload = report.model_dump()
    delays = (1.0, 2.0, 4.0)

    async with httpx.AsyncClient(timeout=15.0, transport=transport) as client:
        for attempt, delay in enumerate(delays, start=1):
            try:
                resp = await client.post(url, json=payload, headers=headers)
                if resp.status_code in (200, 201):
                    return
                if 400 <= resp.status_code < 500:
                    raise RuntimeError(f"Core callback rejected ({resp.status_code}): {resp.text[:300]}")
                logger.warning("Core callback attempt %d got %s: %s", attempt, resp.status_code, resp.text[:200])
            except httpx.RequestError as exc:
                logger.warning("Core callback attempt %d network error: %s", attempt, exc)
            if attempt < len(delays):
                await asyncio.sleep(delay)
        raise RuntimeError(f"Exhausted retries posting investigation report for incident {incident_id}")
