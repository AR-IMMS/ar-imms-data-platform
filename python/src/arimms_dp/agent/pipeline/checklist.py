from __future__ import annotations

from arimms_dp.agent.contracts import ChecklistDraftItem
from arimms_dp.agent.pipeline.investigator import InvestigatorResult
from arimms_dp.agent.pipeline.prefetch import PrefetchResult
from arimms_dp.agent.tools.base import ToolContext, ToolRegistry


async def run_checklist_stage(
    tctx: ToolContext,
    registry: ToolRegistry,
    prefetch: PrefetchResult,
    investigator: InvestigatorResult,
) -> list[ChecklistDraftItem]:
    """Stage 3 (0 LLM, 1 budget call): generate human checklist draft via BM25 over static runbooks."""
    ic = tctx.investigation_ctx
    query_parts = [ic.title]
    for h in investigator.hypotheses[:2]:
        query_parts.append(h.summary)
    for alert in ic.alerts[:5]:
        if alert.rule_uid:
            query_parts.append(alert.rule_uid.replace("-", " ").replace("_", " "))
        alertname = alert.labels.get("alertname")
        if alertname:
            query_parts.append(alertname.replace("-", " ").replace("_", " "))

    symptoms = list(investigator.extracted_symptoms)
    if prefetch.missing_data:
        symptoms.extend(["stale telemetry", "missing_data", "staleness > 90s"])
        query_parts.append("stale telemetry missing_data")

    top_ref = investigator.hypotheses[0].root_asset_ref if investigator.hypotheses else ic.root_asset_ref
    asset_type = None
    if top_ref and top_ref in tctx.asset_map and tctx.asset_map[top_ref].type_code:
        asset_type = tctx.asset_map[top_ref].type_code

    env = await registry.invoke(
        tctx,
        "search_runbooks",
        {
            "query": " ".join(query_parts)[:500],
            "asset_type": asset_type,
            "symptoms": symptoms[:10],
            "k": 3,
        },
    )
    matches = (env.data or {}).get("matches", []) if isinstance(env.data, dict) else []
    if not matches:
        return [
            ChecklistDraftItem(
                step_id="manual-triage-verify",
                title="Review incident alerts, telemetry coverage, and Asset Graph blast radius",
                runbook_ref=None,
                risk="LOW",
            )
        ]

    top_steps = matches[0].get("steps", [])
    return [ChecklistDraftItem.model_validate(step) for step in top_steps]
