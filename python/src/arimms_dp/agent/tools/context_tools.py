from __future__ import annotations

from collections import deque
from typing import Any

from arimms_dp.agent.contracts import CoverageMetadata, ToolResponseEnvelope
from arimms_dp.agent.tools.base import ToolContext, ToolSpec, make_query_ref


async def _handle_get_incident(ctx: ToolContext, args: dict[str, Any]) -> ToolResponseEnvelope:
    inc_id = str(args.get("incident_id", ctx.investigation_ctx.incident_id))
    qref = make_query_ref("get_incident", {"incident_id": inc_id})
    ic = ctx.investigation_ctx
    if inc_id != ic.incident_id:
        return ToolResponseEnvelope(
            data=None,
            coverage=CoverageMetadata(status="missing_data", reason=f"Incident {inc_id} not in dispatch context"),
            truncated=False,
            query_ref=qref,
        )
    return ToolResponseEnvelope(
        data={
            "incident_id": ic.incident_id,
            "title": ic.title,
            "severity": ic.severity,
            "status": ic.status,
            "root_asset_ref": ic.root_asset_ref,
            "asset_refs": ic.asset_refs,
            "blast_radius_asset_refs": ic.blast_radius_asset_refs,
            "alerts": [a.model_dump() for a in ic.alerts[:25]],
            "window": ic.window.model_dump(),
        },
        coverage=CoverageMetadata(status="ok"),
        truncated=len(ic.alerts) > 25,
        query_ref=qref,
    )


async def _handle_get_asset_graph(ctx: ToolContext, args: dict[str, Any]) -> ToolResponseEnvelope:
    asset_ref = str(args["asset_ref"])
    depth = max(1, min(3, int(args.get("depth", 2))))
    edge_kinds = set(args.get("edge_kinds") or [])
    qref = make_query_ref("get_asset_graph", {"asset_ref": asset_ref, "depth": depth, "edge_kinds": sorted(edge_kinds)})

    if asset_ref not in ctx.asset_map and not any(
        e.src_asset_ref == asset_ref or e.dst_asset_ref == asset_ref
        for e in ctx.investigation_ctx.edges
    ):
        return ToolResponseEnvelope(
            data={"nodes": [], "edges": []},
            coverage=CoverageMetadata(status="missing_data", reason=f"Asset {asset_ref} absent from subgraph"),
            truncated=False,
            query_ref=qref,
        )

    visited = {asset_ref}
    queue = deque([(asset_ref, 0)])
    kept_edges = []
    while queue:
        curr, d = queue.popleft()
        if d >= depth:
            continue
        for edge in ctx.investigation_ctx.edges:
            if edge_kinds and edge.kind not in edge_kinds:
                continue
            if edge.src_asset_ref == curr or edge.dst_asset_ref == curr:
                kept_edges.append(edge)
                nxt = edge.dst_asset_ref if edge.src_asset_ref == curr else edge.src_asset_ref
                if nxt not in visited:
                    visited.add(nxt)
                    queue.append((nxt, d + 1))

    dedup_edges = {(e.src_asset_ref, e.dst_asset_ref, e.kind): e.model_dump() for e in kept_edges}
    nodes = [ctx.asset_map[r].model_dump() for r in sorted(visited) if r in ctx.asset_map]
    return ToolResponseEnvelope(
        data={"graph_version": ctx.investigation_ctx.graph_version, "nodes": nodes, "edges": list(dedup_edges.values())},
        coverage=CoverageMetadata(status="ok"),
        truncated=False,
        query_ref=qref,
    )


GET_INCIDENT_SPEC = ToolSpec(
    name="get_incident",
    description="Read the incident summary, linked alerts, affected assets, and investigation window.",
    parameters_schema={
        "type": "object",
        "properties": {"incident_id": {"type": "string"}},
        "required": ["incident_id"],
    },
    handler=_handle_get_incident,
)

GET_ASSET_GRAPH_SPEC = ToolSpec(
    name="get_asset_graph",
    description="Inspect the Asset Graph neighborhood (nodes and contains/runs_on/depends_on/powered_by/cooled_by edges) around an asset_ref.",
    parameters_schema={
        "type": "object",
        "properties": {
            "asset_ref": {"type": "string"},
            "depth": {"type": "integer", "minimum": 1, "maximum": 3},
            "edge_kinds": {"type": "array", "items": {"type": "string"}},
        },
        "required": ["asset_ref"],
    },
    handler=_handle_get_asset_graph,
)
