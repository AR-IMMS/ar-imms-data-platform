from __future__ import annotations

import asyncio
from dataclasses import dataclass

from arimms_dp.agent.contracts import MissingDataFlag, ToolResponseEnvelope
from arimms_dp.agent.tools.base import ToolContext, ToolRegistry
from arimms_dp.agent.tools.health import GET_ASSET_HEALTH_SPEC


@dataclass
class PrefetchResult:
    incident_env: ToolResponseEnvelope
    graph_env: ToolResponseEnvelope
    health_env: ToolResponseEnvelope
    rca_env: ToolResponseEnvelope
    extra_health: dict[str, ToolResponseEnvelope]
    missing_data: list[MissingDataFlag]


def _collect_missing_flag(
    asset_ref: str,
    env: ToolResponseEnvelope,
    seen: set[tuple[str, str]],
    out: list[MissingDataFlag],
) -> None:
    if env.coverage.status == "ok":
        return
    signal = "telemetry"
    if isinstance(env.data, dict) and env.data.get("signal"):
        signal = str(env.data["signal"])
    key = (asset_ref, signal)
    if key in seen:
        return
    seen.add(key)
    out.append(
        MissingDataFlag(
            asset_ref=asset_ref,
            signal=signal,
            status=env.coverage.status,
            staleness_s=env.coverage.staleness_s,
        )
    )


async def run_prefetch_stage(tctx: ToolContext, registry: ToolRegistry) -> PrefetchResult:
    """Stage 1 (0 LLM, 4 budget calls): fetch incident, graph, health staleness, and RCA ranking."""
    ic = tctx.investigation_ctx
    primary_ref = ic.root_asset_ref or (ic.asset_refs[0] if ic.asset_refs else (ic.assets[0].asset_ref if ic.assets else "unknown"))

    incident_env, graph_env, health_env, rca_env = await asyncio.gather(
        registry.invoke(tctx, "get_incident", {"incident_id": ic.incident_id}),
        registry.invoke(tctx, "get_asset_graph", {"asset_ref": primary_ref, "depth": 2}),
        registry.invoke(tctx, "get_asset_health", {"asset_ref": primary_ref}),
        registry.invoke(tctx, "get_rca_ranking", {"incident_id": ic.incident_id, "method": "topology_pagerank"}),
    )

    seen_missing: set[tuple[str, str]] = set()
    missing_data: list[MissingDataFlag] = []
    _collect_missing_flag(primary_ref, health_env, seen_missing, missing_data)

    # Probe secondary affected assets internally so stale/missing flags remain accurate
    # without consuming extra LLM-budget tool calls beyond Stage 1's fixed 4.
    extra_health: dict[str, ToolResponseEnvelope] = {}
    secondary_refs = [r for r in (ic.asset_refs or []) if r != primary_ref][:4]
    if secondary_refs:
        secondary_envs = await asyncio.gather(
            *(GET_ASSET_HEALTH_SPEC.handler(tctx, {"asset_ref": r}) for r in secondary_refs)
        )
        for ref, env in zip(secondary_refs, secondary_envs):
            extra_health[ref] = env
            tctx.recorded_query_refs.add(env.query_ref)
            _collect_missing_flag(ref, env, seen_missing, missing_data)

    # Also surface missing telemetry flagged during RCA scoring
    if isinstance(rca_env.data, dict):
        for item in rca_env.data.get("ranking", []):
            aref = str(item.get("asset_ref", ""))
            tel = item.get("telemetry_summary") or {}
            if aref and tel.get("status") in ("stale", "missing_data", "partial"):
                key = (aref, "telemetry")
                if key not in seen_missing:
                    seen_missing.add(key)
                    missing_data.append(
                        MissingDataFlag(
                            asset_ref=aref,
                            signal="telemetry",
                            status=tel["status"],
                            staleness_s=None,
                        )
                    )

    return PrefetchResult(
        incident_env=incident_env,
        graph_env=graph_env,
        health_env=health_env,
        rca_env=rca_env,
        extra_health=extra_health,
        missing_data=missing_data,
    )
