"""Typed read-only ToolRegistry and default 8 SRE tools for ``SreAgentHarness``."""

from __future__ import annotations

import inspect
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from ai_runtime.harness.core_client import (
    CoreBackendReadOnlyClient,
    _unwrap_data,
)
from ai_runtime.harness.hooks import PostToolHook, PreToolHook
from ai_runtime.web_search import WebSearchProviderPort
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


_CANONICAL_PREFIXES = ("asset:", "rack:", "room:", "site:", "workload:")
_VALID_INCIDENT_STATUSES = frozenset(
    {
        "CANDIDATE",
        "DISMISSED",
        "OPEN",
        "INVESTIGATING",
        "REMEDIATING",
        "VERIFYING",
        "RESOLVED",
        "CLOSED",
    }
)
_ACTIVE_INCIDENT_STATUSES = frozenset(
    {"CANDIDATE", "OPEN", "INVESTIGATING", "REMEDIATING", "VERIFYING"}
)
_ACTIVE_STATUS_ALIASES = frozenset({"ACTIVE", "UNRESOLVED", "NON_TERMINAL"})
_VALID_INCIDENT_SEVERITIES = frozenset({"CRITICAL", "HIGH", "MEDIUM", "LOW"})


def _normalize_incident_status(
    raw_status: str | None,
) -> tuple[str | None, frozenset[str] | None]:
    """Normalize LLM status filter into ``(backend_status, client_filter_set)``."""
    cleaned = (raw_status or "").strip()
    if not cleaned or cleaned.upper() in {"ALL", "ANY", "*"}:
        return None, None
    tokens = [part.strip().upper() for part in cleaned.split(",") if part.strip()]
    if not tokens:
        return None, None
    if len(tokens) == 1:
        token = tokens[0]
        if token in _ACTIVE_STATUS_ALIASES:
            return None, _ACTIVE_INCIDENT_STATUSES
        if token in _VALID_INCIDENT_STATUSES:
            return token, None
        raise ValueError(
            f"Invalid incident status '{raw_status}'. "
            f"Allowed values: ACTIVE, {', '.join(sorted(_VALID_INCIDENT_STATUSES))}."
        )
    expanded: set[str] = set()
    for token in tokens:
        if token in _ACTIVE_STATUS_ALIASES:
            expanded.update(_ACTIVE_INCIDENT_STATUSES)
        elif token in _VALID_INCIDENT_STATUSES:
            expanded.add(token)
        else:
            raise ValueError(
                f"Invalid incident status '{raw_status}'. "
                f"Allowed values: ACTIVE, {', '.join(sorted(_VALID_INCIDENT_STATUSES))}."
            )
    return None, frozenset(expanded)


def _normalize_incident_severity(raw_severity: str | None) -> str | None:
    """Normalize LLM severity filter to the core-backend enum."""
    cleaned = (raw_severity or "").strip()
    if not cleaned or cleaned.upper() in {"ALL", "ANY", "*"}:
        return None
    upper = cleaned.upper()
    if upper in _VALID_INCIDENT_SEVERITIES:
        return upper
    raise ValueError(
        f"Invalid incident severity '{raw_severity}'. "
        f"Allowed values: {', '.join(sorted(_VALID_INCIDENT_SEVERITIES))}."
    )


_ASSET_UUID_RE = re.compile(
    r"\basset:([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\b"
)


def _extract_human_asset_name(asset: Any) -> str | None:
    if not isinstance(asset, dict):
        return None
    for key in ("name", "display_name", "hostname", "host_name"):
        val = asset.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    hardware = asset.get("hardware")
    if isinstance(hardware, dict):
        hostname = hardware.get("hostname")
        if isinstance(hostname, str) and hostname.strip():
            return hostname.strip()
    return None


def _resolve_asset_name_map(
    core_client: CoreBackendReadOnlyClient,
    refs: list[str],
    *,
    max_lookups: int = 15,
) -> dict[str, str]:
    """Resolve ``asset:<uuid>`` strings to human-readable asset names (best-effort)."""
    if not hasattr(core_client, "get_asset"):
        return {}
    uuids: list[str] = []
    seen: set[str] = set()
    for text in refs:
        if not isinstance(text, str):
            continue
        for m in _ASSET_UUID_RE.finditer(text):
            uid = m.group(1)
            lower = uid.lower()
            if lower not in seen:
                seen.add(lower)
                uuids.append(uid)
            if len(uuids) >= max_lookups:
                break
        if len(uuids) >= max_lookups:
            break

    name_map: dict[str, str] = {}
    for uid in uuids:
        try:
            raw = _unwrap_data(core_client.get_asset(uid))
        except Exception:
            continue
        human = _extract_human_asset_name(raw)
        if human:
            name_map[f"asset:{uid}"] = human
            name_map[f"asset:{uid.lower()}"] = human
    return name_map


def _replace_asset_uuids(text: str, name_map: dict[str, str]) -> str:
    if not text or not name_map:
        return text

    def _sub(match: re.Match[str]) -> str:
        full = match.group(0)
        return name_map.get(full) or name_map.get(full.lower()) or full

    return _ASSET_UUID_RE.sub(_sub, text)


def _enrich_incident_item(item: dict[str, Any], name_map: dict[str, str]) -> dict[str, Any]:
    out = dict(item)
    root_ref = out.get("root_asset_ref")
    if isinstance(root_ref, str) and root_ref.strip():
        resolved = name_map.get(root_ref.strip()) or name_map.get(root_ref.strip().lower())
        if resolved:
            out["root_asset_name"] = resolved
    raw_title = out.get("title")
    if isinstance(raw_title, str) and raw_title.strip():
        out["display_title"] = _replace_asset_uuids(raw_title.strip(), name_map)
    return out


def _resolve_canonical_asset(
    core_client: CoreBackendReadOnlyClient,
    raw_ref: str,
) -> tuple[str | None, str | None]:
    """Resolve canonical ``<kind>:<id>`` or human node name (e.g. ``Chennie``).

    Propagates upstream HTTP/network/timeout errors so the harness records
    ``UPSTREAM_ERROR`` instead of silently returning empty results.
    """
    ref = raw_ref.strip()
    if not ref:
        return None, None
    if ref.startswith(_CANONICAL_PREFIXES):
        return ref, ref.split(":", 1)[1]

    search_term = ref.split(":", 1)[1].strip() if ref.startswith("node:") else ref
    if not hasattr(core_client, "search_assets"):
        return ref, search_term

    matches = core_client.search_assets(search_term, limit=5)
    if not matches:
        return None, None

    if len(matches) == 1:
        chosen = matches[0]
    else:
        target_lower = search_term.lower()
        exact_matches = [
            m
            for m in matches
            if any(
                str(m.get(k) or "").strip().lower() == target_lower
                for k in ("id", "node_id", "host_name", "hostname", "display_name", "name")
            )
        ]
        if len(exact_matches) == 1:
            chosen = exact_matches[0]
        else:
            candidates = [
                str(m.get("asset_ref") or m.get("name") or m.get("id") or "?")
                for m in matches[:5]
            ]
            raise ValueError(
                f"Ambiguous asset reference '{raw_ref}': matched multiple assets {candidates}."
            )

    asset_id = str(chosen.get("id") or "").strip()
    asset_ref = str(chosen.get("asset_ref") or (f"asset:{asset_id}" if asset_id else "")).strip()
    return (asset_ref or None), (asset_id or None)


def _deny_asset_scope(tool_name: str, refs: list[str]) -> ToolResultV1:
    return ToolResultV1(
        call_id="",
        tool_name=tool_name,
        ok=False,
        error_code="POLICY_DENIED",
        error_message=f"Asset scope violation for '{tool_name}': {refs} not in allowed_asset_refs.",
    )


def _check_single_asset_scope(
    canonical_ref: str | None,
    ctx: ToolContextV1,
    tool_name: str,
) -> ToolResultV1 | None:
    if ctx.allowed_asset_refs is None:
        return None
    allowed_set = set(ctx.allowed_asset_refs)
    if not canonical_ref or canonical_ref not in allowed_set:
        return _deny_asset_scope(tool_name, [canonical_ref or "<unresolved>"])
    return None


def _extract_incident_asset_refs(incident_data: Any) -> list[str]:
    if not isinstance(incident_data, dict):
        return []
    refs: list[str] = []
    root = incident_data.get("root_asset_ref")
    if isinstance(root, str) and root.strip():
        refs.append(root.strip())
    for key in ("asset_refs", "affected_asset_refs"):
        vals = incident_data.get(key)
        if isinstance(vals, list):
            for item in vals:
                if isinstance(item, str) and item.strip() and item.strip() not in refs:
                    refs.append(item.strip())
    return refs


def _supports_kwarg(fn: Callable[..., Any], name: str) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    if name in sig.parameters:
        return True
    return any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())


def build_default_sre_tool_registry(
    *,
    core_client: CoreBackendReadOnlyClient | None = None,
    retriever: KnowledgeRetriever | None = None,
    web_search_provider: WebSearchProviderPort | None = None,
    metrics_query_fn: Callable[[list[str], list[str] | None, int], tuple[dict[str, Any], list[str], list[EvidenceRef]]] | None = None,
    logs_query_fn: Callable[[str, str | None, int, int], tuple[list[dict[str, Any]], list[EvidenceRef]]] | None = None,
    traces_query_fn: Callable[[str, int, bool, int], tuple[list[dict[str, Any]], list[EvidenceRef]]] | None = None,
    rca_fn: Callable[[str], tuple[dict[str, Any], list[EvidenceRef]]] | None = None,
) -> ToolRegistry:
    """Register the 8 standard read-only SRE tools with safe policies."""
    reg = ToolRegistry()

    def _list_node_incidents(args: dict[str, Any], ctx: ToolContextV1) -> ToolResultV1:
        raw_asset_ref = str(args.get("asset_ref") or "").strip() or None
        days = max(1, min(365, int(args.get("days") or ctx.default_lookback_days)))
        raw_status = str(args.get("status") or "").strip() or None
        raw_severity = str(args.get("severity") or "").strip() or None
        backend_status, status_filter_set = _normalize_incident_status(raw_status)
        severity = _normalize_incident_severity(raw_severity)
        if core_client is None:
            return ToolResultV1(
                call_id="",
                tool_name="list_node_incidents",
                ok=False,
                error_code="NO_DATA",
                error_message="core-backend client is not configured.",
            )
        from_iso = (datetime.now(timezone.utc) - timedelta(days=days)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        resolved_ref: str | None = raw_asset_ref
        search_term: str | None = None
        if raw_asset_ref:
            found_ref, _ = _resolve_canonical_asset(core_client, raw_asset_ref)
            if found_ref is not None:
                denied = _check_single_asset_scope(found_ref, ctx, "list_node_incidents")
                if denied is not None:
                    return denied
                resolved_ref = found_ref
            else:
                if ctx.allowed_asset_refs is not None:
                    return _deny_asset_scope("list_node_incidents", [raw_asset_ref])
                resolved_ref = None
                search_term = (
                    raw_asset_ref.split(":", 1)[1].strip()
                    if raw_asset_ref.startswith("node:")
                    else raw_asset_ref
                )
        elif ctx.allowed_asset_refs is not None:
            return _deny_asset_scope("list_node_incidents", ["<missing>"])

        supports_severity = _supports_kwarg(core_client.list_incidents, "severity")
        kwargs: dict[str, Any] = {
            "asset_ref": resolved_ref,
            "status": backend_status,
            "page_size": 100 if status_filter_set is not None else 25,
        }
        if _supports_kwarg(core_client.list_incidents, "from_iso"):
            kwargs["from_iso"] = from_iso
        if search_term and _supports_kwarg(core_client.list_incidents, "search"):
            kwargs["search"] = search_term
        if severity and supports_severity:
            kwargs["severity"] = severity
        if status_filter_set is not None and _supports_kwarg(core_client.list_incidents, "sort"):
            kwargs["sort"] = "opened_at_desc"

        data = core_client.list_incidents(**kwargs)
        items = data.get("data") if isinstance(data, dict) and isinstance(data.get("data"), list) else []
        if status_filter_set is not None:
            items = [
                it
                for it in items
                if isinstance(it, dict)
                and str(it.get("status") or "").upper() in status_filter_set
            ]
        if severity and not supports_severity:
            items = [
                it
                for it in items
                if isinstance(it, dict)
                and str(it.get("severity") or "").upper() == severity
            ]
        if status_filter_set is not None:
            items = items[:25]
        refs_to_resolve: list[str] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            for field in ("root_asset_ref", "title"):
                val = item.get(field)
                if isinstance(val, str) and val.strip():
                    refs_to_resolve.append(val)
        name_map = _resolve_asset_name_map(core_client, refs_to_resolve)
        enriched_items = [
            _enrich_incident_item(item, name_map) if isinstance(item, dict) else item
            for item in items
        ]
        inc_citations: list[dict[str, str]] = []
        for item in enriched_items[:8]:
            if not isinstance(item, dict):
                continue
            inc_id = str(item.get("incident_id") or "").strip()
            if not inc_id:
                continue
            display_title = str(item.get("display_title") or item.get("title") or inc_id).strip()
            inc_citations.append(
                {
                    "doc_id": inc_id,
                    "title": display_title[:160],
                    "source": "incident",
                    "source_uri": f"/incidents/{inc_id}",
                }
            )
        query_parts = [f"asset_ref={resolved_ref or '*'}", f"from={from_iso}"]
        if backend_status:
            query_parts.append(f"status={backend_status}")
        if severity and supports_severity:
            query_parts.append(f"severity={severity}")
        return ToolResultV1(
            call_id="",
            tool_name="list_node_incidents",
            ok=True,
            data={
                "requested_asset_ref": raw_asset_ref,
                "asset_ref": resolved_ref,
                "status": raw_status.upper() if raw_status else None,
                "severity": severity,
                "days": days,
                "from": from_iso,
                "incidents": enriched_items,
                "citations": inc_citations,
            },
            evidence_refs=[
                EvidenceRef(
                    source="core_api",
                    query_ref=f"GET /api/v1/internal/sre/incidents?{'&'.join(query_parts)}",
                )
            ],
        )

    def _get_incident_detail(args: dict[str, Any], ctx: ToolContextV1) -> ToolResultV1:
        incident_id = str(args.get("incident_id") or "").strip()
        if not incident_id:
            raise ValueError("incident_id is required")
        if core_client is None:
            return ToolResultV1(
                call_id="", tool_name="get_incident_detail", ok=False,
                error_code="NO_DATA", error_message="core-backend client is not configured.",
            )
        data = _unwrap_data(core_client.get_incident(incident_id))
        if ctx.allowed_asset_refs is not None:
            allowed_set = set(ctx.allowed_asset_refs)
            inc_refs = _extract_incident_asset_refs(data)
            if not inc_refs or not any(ref in allowed_set for ref in inc_refs):
                return _deny_asset_scope("get_incident_detail", inc_refs or [incident_id])
        enriched = data
        if isinstance(data, dict):
            refs_to_resolve = [
                str(v)
                for v in (data.get("root_asset_ref"), data.get("title"), *(data.get("asset_refs") or []))
                if isinstance(v, str) and v.strip()
            ]
            name_map = _resolve_asset_name_map(core_client, refs_to_resolve)
            enriched = _enrich_incident_item(data, name_map)
            inc_id = str(enriched.get("incident_id") or incident_id).strip()
            display_title = str(enriched.get("display_title") or enriched.get("title") or inc_id).strip()
            enriched["citations"] = [
                {
                    "doc_id": inc_id,
                    "title": display_title[:160],
                    "source": "incident",
                    "source_uri": f"/incidents/{inc_id}",
                }
            ]
        return ToolResultV1(
            call_id="", tool_name="get_incident_detail", ok=True, data=enriched,
            evidence_refs=[
                EvidenceRef(
                    source="core_api",
                    query_ref=f"GET /api/v1/internal/sre/incidents/{incident_id}",
                )
            ],
        )

    def _get_asset_topology(args: dict[str, Any], ctx: ToolContextV1) -> ToolResultV1:
        raw_ref = str(args.get("asset_ref") or "").strip()
        if not raw_ref:
            raise ValueError("asset_ref is required")
        if core_client is None:
            return ToolResultV1(
                call_id="", tool_name="get_asset_topology", ok=False,
                error_code="NO_DATA", error_message="core-backend client is not configured.",
            )
        canonical_ref, asset_id = _resolve_canonical_asset(core_client, raw_ref)
        if not canonical_ref or not asset_id:
            return ToolResultV1(
                call_id="",
                tool_name="get_asset_topology",
                ok=False,
                error_code="NO_DATA",
                error_message=f"Asset '{raw_ref}' was not found in core-backend.",
            )
        denied = _check_single_asset_scope(canonical_ref, ctx, "get_asset_topology")
        if denied is not None:
            return denied
        asset = (
            _unwrap_data(core_client.get_asset(asset_id))
            if canonical_ref.startswith("asset:")
            else None
        )
        blast = _unwrap_data(core_client.get_blast_radius(canonical_ref, depth=2))
        asset_label = _extract_human_asset_name(asset) or canonical_ref
        return ToolResultV1(
            call_id="", tool_name="get_asset_topology", ok=True,
            data={
                "asset_ref": canonical_ref,
                "asset_name": asset_label,
                "asset": asset,
                "blast_radius": blast,
                "citations": [
                    {
                        "doc_id": asset_id,
                        "title": asset_label,
                        "source": "asset",
                        "source_uri": "/assets",
                    }
                ],
            },
            evidence_refs=[
                EvidenceRef(
                    source="core_api",
                    query_ref=f"GET /api/v1/internal/sre/asset-graph/blast-radius?asset_ref={canonical_ref}&depth=2",
                )
            ],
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
        description=(
            "List incidents over the past N days. Accepts optional canonical asset:<id> "
            "or human node/asset name (e.g. 'srv-api-prod-01'), optional status filter "
            "(use 'ACTIVE' for all non-terminal incidents), and optional severity filter."
        ),
        parameters_json_schema={
            "type": "object",
            "properties": {
                "asset_ref": {"type": "string"},
                "days": {"type": "integer", "minimum": 1, "maximum": 365},
                "status": {
                    "type": "string",
                    "enum": [
                        "ACTIVE",
                        "CANDIDATE",
                        "OPEN",
                        "INVESTIGATING",
                        "REMEDIATING",
                        "VERIFYING",
                        "RESOLVED",
                        "CLOSED",
                        "DISMISSED",
                    ],
                    "description": (
                        "Filter by incident lifecycle status. Use 'ACTIVE' for all "
                        "open/non-terminal incidents (CANDIDATE, OPEN, INVESTIGATING, "
                        "REMEDIATING, VERIFYING)."
                    ),
                },
                "severity": {
                    "type": "string",
                    "enum": ["CRITICAL", "HIGH", "MEDIUM", "LOW"],
                    "description": "Filter by incident severity.",
                },
            },
        },
        handler=_list_node_incidents,
        policy=ToolPolicyV1(
            required_permissions=["incident:read"],
            requires_asset_scope=True,
        ),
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
        policy=ToolPolicyV1(
            required_permissions=["incident:read"],
            requires_asset_scope=True,
        ),
    )
    reg.register(
        name="get_asset_topology",
        description="Fetch asset details, discovered stacks, and blast-radius dependency graph. Accepts canonical asset:<id> or a human node/asset name (e.g. 'Chennie').",
        parameters_json_schema={
            "type": "object",
            "required": ["asset_ref"],
            "properties": {"asset_ref": {"type": "string"}},
        },
        handler=_get_asset_topology,
        policy=ToolPolicyV1(
            required_permissions=["asset:read"],
            requires_asset_scope=True,
        ),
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
        policy=ToolPolicyV1(
            required_permissions=["monitoring:read"],
            requires_asset_scope=True,
        ),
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
        policy=ToolPolicyV1(
            required_permissions=["monitoring:read"],
            requires_asset_scope=True,
        ),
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
    # Domain: maintenance & scheduling (bounded read-only context)
    if core_client is not None:
        def _list_maintenance_activities(args: dict[str, Any], ctx: ToolContextV1) -> ToolResultV1:
            raw_asset_ref = str(args.get("asset_ref") or "").strip() or None
            incident_id = str(args.get("incident_id") or "").strip() or None
            status = str(args.get("status") or "").strip() or None
            days = max(1, min(90, int(args.get("days") or 30)))
            limit = max(1, min(25, int(args.get("limit") or 10)))

            resolved_ref: str | None = None
            asset_id: str | None = None
            if raw_asset_ref:
                found_ref, found_id = _resolve_canonical_asset(core_client, raw_asset_ref)
                if found_ref is None or found_id is None:
                    return ToolResultV1(
                        call_id="",
                        tool_name="list_maintenance_activities",
                        ok=False,
                        error_code="NO_DATA",
                        error_message=f"Asset '{raw_asset_ref}' was not found.",
                    )
                denied = _check_single_asset_scope(found_ref, ctx, "list_maintenance_activities")
                if denied is not None:
                    return denied
                resolved_ref, asset_id = found_ref, found_id

            raw = core_client.list_maintenance_activities(
                asset_id=asset_id,
                incident_id=incident_id,
                status=status,
                lookback_days=days,
                page_size=limit,
            )
            items = raw.get("data") if isinstance(raw, dict) and isinstance(raw.get("data"), list) else []
            refs: list[str] = []
            for item in items:
                if isinstance(item, dict):
                    for aid in item.get("asset_ids") or []:
                        if isinstance(aid, str) and aid.strip():
                            refs.append(aid if aid.startswith("asset:") else f"asset:{aid}")
            name_map = _resolve_asset_name_map(core_client, refs)
            enriched: list[dict[str, Any]] = []
            citations: list[dict[str, str]] = []
            for item in items:
                if not isinstance(item, dict):
                    continue
                copy = dict(item)
                names = [
                    name_map.get(f"asset:{aid}") or name_map.get(f"asset:{aid.lower()}") or aid
                    for aid in (copy.get("asset_ids") or [])
                    if isinstance(aid, str)
                ]
                if names:
                    copy["asset_names"] = names
                enriched.append(copy)
                act_id = str(copy.get("activity_id") or "").strip()
                if act_id and len(citations) < 6:
                    citations.append(
                        {
                            "doc_id": act_id,
                            "title": str(copy.get("title") or act_id)[:120],
                            "source": "maintenance",
                            "source_uri": f"/maintenance?activityId={act_id}",
                        }
                    )
            return ToolResultV1(
                call_id="",
                tool_name="list_maintenance_activities",
                ok=True,
                data={
                    "asset_ref": resolved_ref,
                    "lookback_days": days,
                    "activities": enriched,
                    "citations": citations,
                },
                evidence_refs=[
                    EvidenceRef(
                        source="core_api",
                        query_ref=f"GET /api/v1/internal/sre/maintenance-activities?asset_id={asset_id or '*'}&lookback_days={days}",
                    )
                ],
            )

        def _list_maintenance_windows(args: dict[str, Any], ctx: ToolContextV1) -> ToolResultV1:
            raw_asset_ref = str(args.get("asset_ref") or "").strip() or None
            status = str(args.get("status") or "").strip() or None
            past_days = max(0, min(60, int(args.get("past_days") if args.get("past_days") is not None else 7)))
            future_days = max(1, min(60, int(args.get("future_days") or 14)))
            limit = max(1, min(25, int(args.get("limit") or 10)))
            include_freezes = bool(args.get("include_change_freezes", True))

            asset_id: str | None = None
            if raw_asset_ref:
                found_ref, found_id = _resolve_canonical_asset(core_client, raw_asset_ref)
                if found_ref is None or found_id is None:
                    return ToolResultV1(
                        call_id="",
                        tool_name="list_maintenance_windows",
                        ok=False,
                        error_code="NO_DATA",
                        error_message=f"Asset '{raw_asset_ref}' was not found.",
                    )
                denied = _check_single_asset_scope(found_ref, ctx, "list_maintenance_windows")
                if denied is not None:
                    return denied
                asset_id = found_id

            now = datetime.now(timezone.utc)
            from_utc = (now - timedelta(days=past_days)).strftime("%Y-%m-%dT%H:%M:%SZ")
            to_utc = (now + timedelta(days=future_days)).strftime("%Y-%m-%dT%H:%M:%SZ")
            win_raw = core_client.list_scheduling_windows(
                asset_id=asset_id,
                status=status,
                from_utc=from_utc,
                to_utc=to_utc,
                page_size=limit,
            )
            windows = win_raw.get("data") if isinstance(win_raw, dict) and isinstance(win_raw.get("data"), list) else []
            freezes: list[Any] = []
            if include_freezes:
                frz_raw = core_client.list_change_freezes(
                    status="ACTIVE",
                    from_utc=(now - timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    to_utc=to_utc,
                    page_size=10,
                )
                if isinstance(frz_raw, dict) and isinstance(frz_raw.get("data"), list):
                    freezes = frz_raw["data"]

            citations: list[dict[str, str]] = []
            for w in windows[:6]:
                if isinstance(w, dict):
                    wid = str(w.get("window_id") or "").strip()
                    if wid:
                        citations.append(
                            {
                                "doc_id": wid,
                                "title": str(w.get("title") or wid)[:120],
                                "source": "scheduling",
                                "source_uri": "/maintenance",
                            }
                        )
            return ToolResultV1(
                call_id="",
                tool_name="list_maintenance_windows",
                ok=True,
                data={
                    "from_utc": from_utc,
                    "to_utc": to_utc,
                    "windows": windows,
                    "active_change_freezes": freezes,
                    "citations": citations,
                },
                evidence_refs=[
                    EvidenceRef(
                        source="core_api",
                        query_ref=f"GET /api/v1/internal/sre/scheduling/windows?asset_id={asset_id or '*'}&from_utc={from_utc}",
                    )
                ],
            )

        reg.register(
            name="list_maintenance_activities",
            description=(
                "List recent Ticket-driven Maintenance Activities (bounded default 30d window, max 25 items). "
                "Accepts canonical asset:<id> or a human node name (e.g. 'Chennie')."
            ),
            parameters_json_schema={
                "type": "object",
                "properties": {
                    "asset_ref": {"type": "string"},
                    "incident_id": {"type": "string"},
                    "status": {
                        "type": "string",
                        "enum": ["PLANNED", "IN_PROGRESS", "COMPLETED", "ABORTED", "CANCELLED"],
                    },
                    "days": {"type": "integer", "minimum": 1, "maximum": 90},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 25},
                },
            },
            handler=_list_maintenance_activities,
            policy=ToolPolicyV1(required_permissions=["maintenance:read"]),
        )
        reg.register(
            name="list_maintenance_windows",
            description=(
                "List scheduled/active Maintenance Windows and active Change Freezes "
                "(bounded default [now-7d, now+14d], max 25 windows)."
            ),
            parameters_json_schema={
                "type": "object",
                "properties": {
                    "asset_ref": {"type": "string"},
                    "status": {
                        "type": "string",
                        "enum": ["SCHEDULED", "ACTIVE", "COMPLETED", "CANCELLED"],
                    },
                    "past_days": {"type": "integer", "minimum": 0, "maximum": 60},
                    "future_days": {"type": "integer", "minimum": 1, "maximum": 60},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 25},
                    "include_change_freezes": {"type": "boolean"},
                },
            },
            handler=_list_maintenance_windows,
            policy=ToolPolicyV1(required_permissions=["scheduling:read"]),
        )

    # Domain: public web search (pluggable, cached, circuit-broken)
    if web_search_provider is not None:
        def _search_web(args: dict[str, Any], _ctx: ToolContextV1) -> ToolResultV1:
            query = str(args.get("query") or "").strip()
            if not query:
                raise ValueError("query is required")
            max_results = max(1, min(8, int(args.get("max_results") or 5)))
            results = web_search_provider.search(query, max_results=max_results)
            citations = [
                {
                    "doc_id": r.domain,
                    "title": r.title,
                    "source": "web",
                    "source_uri": r.url,
                }
                for r in results
            ]
            ev_refs = [EvidenceRef(source="web", query_ref=r.url) for r in results]
            return ToolResultV1(
                call_id="",
                tool_name="search_web",
                ok=True,
                data={
                    "provider": web_search_provider.provider_name,
                    "query": query,
                    "results": [r.model_dump() for r in results],
                    "citations": citations,
                },
                evidence_refs=ev_refs,
            )

        reg.register(
            name="search_web",
            description=(
                "Search the public web for official vendor documentation, CVEs, error codes, "
                "or troubleshooting guides and return verifiable reference URLs."
            ),
            parameters_json_schema={
                "type": "object",
                "required": ["query"],
                "properties": {
                    "query": {"type": "string"},
                    "max_results": {"type": "integer", "minimum": 1, "maximum": 8},
                },
            },
            handler=_search_web,
            policy=ToolPolicyV1(max_calls_per_run=3, timeout_s=25.0),
        )
    if rca_fn is not None:
        reg.register(
            name="run_deterministic_rca",
            description="Execute the 6-block arimms_dp deterministic anomaly & PageRank RCA pipeline for an incident.",
            parameters_json_schema={
                "type": "object",
                "required": ["incident_id"],
                "properties": {"incident_id": {"type": "string"}},
            },
            handler=_run_deterministic_rca,
            policy=ToolPolicyV1(
                required_permissions=["incident:read"],
                requires_asset_scope=True,
            ),
        )
    return reg
