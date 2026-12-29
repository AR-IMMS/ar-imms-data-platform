"""Typed read-only ToolRegistry and default 8 SRE tools for ``SreAgentHarness``."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from ai_runtime.harness.core_client import CoreBackendReadOnlyClient
from ai_runtime.harness.hooks import PostToolHook, PreToolHook
from contracts.common import EvidenceRef
from contracts.v1 import (
    LLMToolSpec,
    ToolContextV1,
    ToolPolicyV1,
    ToolResultV1,
)
from knowledge.retriever import KnowledgeRetriever

ToolHandler = Callable[[dict[str, Any], ToolContextV1], ToolResultV1]


@dataclass(frozen=True)
class RegisteredTool:
    spec: LLMToolSpec
    policy: ToolPolicyV1
    handler: ToolHandler


class ToolRegistry:
    """Registry managing read-only tools behind ``PreToolHook`` and ``PostToolHook``."""

    def __init__(
        self,
        *,
        pre_hook: PreToolHook | None = None,
        post_hook: PostToolHook | None = None,
    ) -> None:
        self._tools: dict[str, RegisteredTool] = {}
        self._pre_hook = pre_hook or PreToolHook()
        self._post_hook = post_hook or PostToolHook()

    def register(
        self,
        *,
        name: str,
        description: str,
        parameters_json_schema: dict[str, Any],
        handler: ToolHandler,
        policy: ToolPolicyV1 | None = None,
    ) -> None:
        spec = LLMToolSpec(
            name=name,
            description=description,
            parameters_json_schema=parameters_json_schema,
        )
        self._tools[name] = RegisteredTool(
            spec=spec,
            policy=policy or ToolPolicyV1(),
            handler=handler,
        )

    def specs(self) -> list[LLMToolSpec]:
        return [entry.spec for entry in self._tools.values()]

    def has(self, name: str) -> bool:
        return name in self._tools

    def execute(
        self,
        call_id: str,
        name: str,
        arguments: dict[str, Any],
        context: ToolContextV1,
        call_counts: dict[str, int],
    ) -> ToolResultV1:
        entry = self._tools.get(name)
        if entry is None:
            return ToolResultV1(
                call_id=call_id,
                tool_name=name,
                ok=False,
                error_code="INVALID_ARGS",
                error_message=f"Unknown tool '{name}'. Available tools: {sorted(self._tools.keys())}.",
            )

        allowed, err_code, err_msg = self._pre_hook.check(
            name, arguments, entry.policy, context, call_counts
        )
        if not allowed:
            return ToolResultV1(
                call_id=call_id,
                tool_name=name,
                ok=False,
                error_code=err_code,  # type: ignore[arg-type]
                error_message=err_msg,
            )

        call_counts[name] = call_counts.get(name, 0) + 1
        t0 = time.monotonic()
        try:
            raw = entry.handler(arguments, context)
            elapsed_ms = int((time.monotonic() - t0) * 1000)
            result = raw.model_copy(
                update={"call_id": call_id, "tool_name": name, "duration_ms": elapsed_ms}
            )
        except ValueError as exc:
            elapsed_ms = int((time.monotonic() - t0) * 1000)
            result = ToolResultV1(
                call_id=call_id,
                tool_name=name,
                ok=False,
                error_code="INVALID_ARGS",
                error_message=str(exc),
                duration_ms=elapsed_ms,
            )
        except TimeoutError as exc:
            elapsed_ms = int((time.monotonic() - t0) * 1000)
            result = ToolResultV1(
                call_id=call_id,
                tool_name=name,
                ok=False,
                error_code="TIMEOUT",
                error_message=str(exc) or f"Tool '{name}' timed out.",
                duration_ms=elapsed_ms,
            )
        except Exception as exc:
            elapsed_ms = int((time.monotonic() - t0) * 1000)
            result = ToolResultV1(
                call_id=call_id,
                tool_name=name,
                ok=False,
                error_code="UPSTREAM_ERROR",
                error_message=f"{type(exc).__name__}: {exc}",
                duration_ms=elapsed_ms,
            )
        return self._post_hook.process(result, entry.policy)


def build_default_sre_tool_registry(
    *,
    core_client: CoreBackendReadOnlyClient | None = None,
    retriever: KnowledgeRetriever | None = None,
    metrics_query_fn: Callable[[list[str], list[str] | None, int], tuple[dict[str, Any], list[str], list[EvidenceRef]]] | None = None,
    logs_query_fn: Callable[[str, str | None, int, int], tuple[list[dict[str, Any]], list[EvidenceRef]]] | None = None,
    traces_query_fn: Callable[[str, int, bool, int], tuple[list[dict[str, Any]], list[EvidenceRef]]] | None = None,
    rca_fn: Callable[[str], tuple[dict[str, Any], list[EvidenceRef]]] | None = None,
) -> ToolRegistry:
    """Register the 8 standard read-only SRE tools with safe policies."""
    reg = ToolRegistry()

    def _list_node_incidents(args: dict[str, Any], ctx: ToolContextV1) -> ToolResultV1:
        asset_ref = str(args.get("asset_ref") or "").strip() or None
        days = max(1, min(365, int(args.get("days") or ctx.default_lookback_days)))
        status = str(args.get("status") or "").strip() or None
        if core_client is None:
            return ToolResultV1(
                call_id="",
                tool_name="list_node_incidents",
                ok=False,
                error_code="NO_DATA",
                error_message="core-backend client is not configured.",
            )
        data = core_client.list_incidents(asset_ref=asset_ref, status=status, page_size=25)
        items = data.get("data") if isinstance(data, dict) and isinstance(data.get("data"), list) else []
        return ToolResultV1(
            call_id="",
            tool_name="list_node_incidents",
            ok=True,
            data={"asset_ref": asset_ref, "days": days, "incidents": items},
            evidence_refs=[
                EvidenceRef(
                    source="core_api",
                    query_ref=f"GET /api/v1/incidents?asset_ref={asset_ref or '*'}&days={days}",
                )
            ],
        )

    def _get_incident_detail(args: dict[str, Any], _ctx: ToolContextV1) -> ToolResultV1:
        incident_id = str(args.get("incident_id") or "").strip()
        if not incident_id:
            raise ValueError("incident_id is required")
        if core_client is None:
            return ToolResultV1(
                call_id="", tool_name="get_incident_detail", ok=False,
                error_code="NO_DATA", error_message="core-backend client is not configured.",
            )
        data = core_client.get_incident(incident_id)
        return ToolResultV1(
            call_id="", tool_name="get_incident_detail", ok=True, data=data,
            evidence_refs=[EvidenceRef(source="core_api", query_ref=f"GET /api/v1/incidents/{incident_id}")],
        )

    def _get_asset_topology(args: dict[str, Any], _ctx: ToolContextV1) -> ToolResultV1:
        asset_ref = str(args.get("asset_ref") or "").strip()
        if not asset_ref:
            raise ValueError("asset_ref is required")
        if core_client is None:
            return ToolResultV1(
                call_id="", tool_name="get_asset_topology", ok=False,
                error_code="NO_DATA", error_message="core-backend client is not configured.",
            )
        asset_id = asset_ref.split(":", 1)[-1]
        asset = core_client.get_asset(asset_id)
        blast = core_client.get_blast_radius(asset_ref, depth=2)
        return ToolResultV1(
            call_id="", tool_name="get_asset_topology", ok=True,
            data={"asset": asset, "blast_radius": blast},
            evidence_refs=[EvidenceRef(source="core_api", query_ref=f"GET /api/v1/asset-graph/blast-radius?asset_ref={asset_ref}")],
        )

    def _query_metrics_catalog(args: dict[str, Any], _ctx: ToolContextV1) -> ToolResultV1:
        refs = [str(r).strip() for r in (args.get("asset_refs") or []) if str(r).strip()]
        single = str(args.get("asset_ref") or "").strip()
        if single and single not in refs:
            refs.append(single)
        groups = [str(g).strip() for g in (args.get("groups") or []) if str(g).strip()] or None
        window_m = max(1, min(1440, int(args.get("window_minutes") or 60)))
        if metrics_query_fn is None:
            return ToolResultV1(
                call_id="", tool_name="query_metrics_catalog", ok=False,
                error_code="NO_DATA", error_message="Metrics client is not configured.",
                missing_metrics=groups or ["all"],
            )
        summary, missing, ev_refs = metrics_query_fn(refs, groups, window_m)
        return ToolResultV1(
            call_id="", tool_name="query_metrics_catalog", ok=True,
            data=summary, missing_metrics=missing, evidence_refs=ev_refs,
        )

    def _query_loki_logs(args: dict[str, Any], _ctx: ToolContextV1) -> ToolResultV1:
        asset_ref = str(args.get("asset_ref") or "").strip()
        service = str(args.get("service") or "").strip() or None
        window_m = max(1, min(360, int(args.get("window_minutes") or 60)))
        limit = max(1, min(100, int(args.get("limit") or 50)))
        if logs_query_fn is None:
            return ToolResultV1(
                call_id="", tool_name="query_loki_logs", ok=False,
                error_code="NO_DATA", error_message="Loki logs client is not configured.",
            )
        rows, ev_refs = logs_query_fn(asset_ref, service, window_m, limit)
        return ToolResultV1(call_id="", tool_name="query_loki_logs", ok=True, data=rows, evidence_refs=ev_refs)

    def _query_tempo_traces(args: dict[str, Any], _ctx: ToolContextV1) -> ToolResultV1:
        service = str(args.get("service") or "").strip()
        window_m = max(1, min(120, int(args.get("window_minutes") or 60)))
        only_errors = bool(args.get("only_errors", True))
        limit = max(1, min(20, int(args.get("limit") or 10)))
        if traces_query_fn is None:
            return ToolResultV1(
                call_id="", tool_name="query_tempo_traces", ok=False,
                error_code="NO_DATA", error_message="Tempo traces client is not configured.",
            )
        rows, ev_refs = traces_query_fn(service, window_m, only_errors, limit)
        return ToolResultV1(call_id="", tool_name="query_tempo_traces", ok=True, data=rows, evidence_refs=ev_refs)

    def _search_knowledge(args: dict[str, Any], _ctx: ToolContextV1) -> ToolResultV1:
        query = str(args.get("query") or "").strip()
        if not query:
            raise ValueError("query is required")
        if retriever is None:
            return ToolResultV1(
                call_id="", tool_name="search_knowledge", ok=False,
                error_code="NO_DATA", error_message="Qdrant retriever is not configured.",
            )
        ans = retriever.answer(
            query,
            asset_type=str(args.get("asset_type") or "").strip() or None,
            service=str(args.get("service") or "").strip() or None,
            domain=str(args.get("domain") or "").strip() or None,
            limit=5,
        )
        ev_refs = [
            EvidenceRef(source="qdrant", query_ref=str(c.get("source_uri") or c.get("doc_id")))
            for c in ans.citations
            if c.get("source_uri") or c.get("doc_id")
        ]
        return ToolResultV1(
            call_id="", tool_name="search_knowledge", ok=True,
            data=ans.model_dump(), evidence_refs=ev_refs,
        )

    def _run_deterministic_rca(args: dict[str, Any], _ctx: ToolContextV1) -> ToolResultV1:
        incident_id = str(args.get("incident_id") or "").strip()
        if not incident_id:
            raise ValueError("incident_id is required")
        if rca_fn is None:
            return ToolResultV1(
                call_id="", tool_name="run_deterministic_rca", ok=False,
                error_code="NO_DATA", error_message="RCA pipeline is not configured.",
            )
        bundle, ev_refs = rca_fn(incident_id)
        return ToolResultV1(
            call_id="", tool_name="run_deterministic_rca", ok=True,
            data=bundle, evidence_refs=ev_refs,
        )

    reg.register(
        name="list_node_incidents",
        description="List historical incidents for an asset_ref over the past N days.",
        parameters_json_schema={
            "type": "object",
            "properties": {
                "asset_ref": {"type": "string"},
                "days": {"type": "integer", "minimum": 1, "maximum": 365},
                "status": {"type": "string"},
            },
        },
        handler=_list_node_incidents,
        policy=ToolPolicyV1(required_permissions=["incident:read"]),
    )
    reg.register(
        name="get_incident_detail",
        description="Fetch full detail, alerts, blast radius, and prior investigation for an incident_id.",
        parameters_json_schema={
            "type": "object",
            "required": ["incident_id"],
            "properties": {"incident_id": {"type": "string"}},
        },
        handler=_get_incident_detail,
        policy=ToolPolicyV1(required_permissions=["incident:read"]),
    )
    reg.register(
        name="get_asset_topology",
        description="Fetch asset details, discovered stacks, and blast-radius dependency graph.",
        parameters_json_schema={
            "type": "object",
            "required": ["asset_ref"],
            "properties": {"asset_ref": {"type": "string"}},
        },
        handler=_get_asset_topology,
        policy=ToolPolicyV1(required_permissions=["asset:read"]),
    )
    reg.register(
        name="query_metrics_catalog",
        description="Query Prometheus metrics from YAML catalog groups (cpu, memory, storage, network, thermal_hardware, service_red).",
        parameters_json_schema={
            "type": "object",
            "properties": {
                "asset_refs": {"type": "array", "items": {"type": "string"}},
                "groups": {"type": "array", "items": {"type": "string"}},
                "window_minutes": {"type": "integer", "minimum": 1, "maximum": 1440},
            },
        },
        handler=_query_metrics_catalog,
        policy=ToolPolicyV1(required_permissions=["monitoring:read"]),
    )
    reg.register(
        name="query_loki_logs",
        description="Search recent error logs for an asset_ref or service (max 6h, 100 lines).",
        parameters_json_schema={
            "type": "object",
            "required": ["asset_ref"],
            "properties": {
                "asset_ref": {"type": "string"},
                "service": {"type": "string"},
                "window_minutes": {"type": "integer", "minimum": 1, "maximum": 360},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100},
            },
        },
        handler=_query_loki_logs,
        policy=ToolPolicyV1(required_permissions=["monitoring:read"]),
    )
    reg.register(
        name="query_tempo_traces",
        description="Search recent slow/error traces for a service (max 2h, 20 traces).",
        parameters_json_schema={
            "type": "object",
            "required": ["service"],
            "properties": {
                "service": {"type": "string"},
                "window_minutes": {"type": "integer", "minimum": 1, "maximum": 120},
                "only_errors": {"type": "boolean"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 20},
            },
        },
        handler=_query_tempo_traces,
        policy=ToolPolicyV1(required_permissions=["monitoring:read"]),
    )
    reg.register(
        name="search_knowledge",
        description="Hybrid search over linked Runbooks and engineer-verified Incident Cases in Qdrant.",
        parameters_json_schema={
            "type": "object",
            "required": ["query"],
            "properties": {
                "query": {"type": "string"},
                "asset_type": {"type": "string"},
                "service": {"type": "string"},
                "domain": {"type": "string"},
            },
        },
        handler=_search_knowledge,
    )
    reg.register(
        name="run_deterministic_rca",
        description="Execute the 6-block arimms_dp deterministic anomaly & PageRank RCA pipeline for an incident.",
        parameters_json_schema={
            "type": "object",
            "required": ["incident_id"],
            "properties": {"incident_id": {"type": "string"}},
        },
        handler=_run_deterministic_rca,
        policy=ToolPolicyV1(required_permissions=["incident:read"]),
    )
    return reg
