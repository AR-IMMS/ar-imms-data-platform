"""Immutable IncidentSnapshotV1 builder using Fixed Multi-Horizon Lookback."""

from __future__ import annotations

import hashlib
import json
import logging
import re
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)

from contracts.common import EvidenceRef
from contracts.v1 import (
    AssetGraphEdgeV1,
    AssetGraphNodeV1,
    AssetGraphSnapshotV1,
    EvidenceRequestV1,
    IncidentSnapshotV1,
    InvestigationRequestV1,
    SnapshotArtifactURIsV1,
)
from snapshot_builder.clients.base import (
    EventsQueryClient,
    LogsQueryClient,
    MetricsQueryClient,
    TracesQueryClient,
)
from snapshot_builder.horizons import (
    compute_expanded_horizon,
    compute_fixed_horizons,
    compute_t_true_start_ms,
)
from snapshot_builder.schemas import (
    LOGS_SNAPSHOT_SCHEMA,
    METRICS_SNAPSHOT_SCHEMA,
    TRACES_SNAPSHOT_SCHEMA,
    encode_parquet_bytes,
)
from storage.store import Store

_ACTIVE_EDGES = {"contains", "runs_on", "depends_on", "cooled_by"}
_SAFE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _safe_segment(value: str) -> str:
    return _SAFE_SEGMENT_RE.sub("_", value.strip()) or "unknown"


def compute_manifest_sha256(manifest_dict: dict[str, Any]) -> str:
    """Compute canonical SHA-256 over manifest fields excluding ``sha256``."""
    copy = {k: v for k, v in manifest_dict.items() if k != "sha256"}
    canonical = json.dumps(copy, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
    return hashlib.sha256(canonical).hexdigest()


def _extract_asset_graph(req: InvestigationRequestV1) -> AssetGraphSnapshotV1:
    """Build a defensive 4-edge AssetGraphSnapshotV1 excluding PDU/powered_by."""
    raw_nodes = req.assets or list(req.topology.get("nodes", []))
    raw_edges = req.edges or list(req.topology.get("edges", []))
    graph_version = str(req.topology.get("graph_version") or "unknown")
    generated_at = str(
        req.topology.get("generated_at")
        or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    )

    nodes: list[AssetGraphNodeV1] = []
    node_refs: set[str] = set()
    for item in raw_nodes:
        asset_type = item.get("asset_type") or item.get("type_code")
        if asset_type and str(asset_type).strip().upper() == "PDU":
            continue
        ref = str(item.get("ref") or item.get("asset_ref") or "").strip()
        if not ref:
            continue
        kind_raw = str(item.get("kind") or (ref.split(":", 1)[0] if ":" in ref else "asset"))
        kind = kind_raw if kind_raw in {"site", "room", "rack", "asset", "workload"} else "asset"
        labels: dict[str, str] = {}
        if isinstance(item.get("labels"), dict):
            labels.update({str(k): str(v) for k, v in item["labels"].items()})
        if isinstance(item.get("telemetry"), dict):
            labels.update({str(k): str(v) for k, v in item["telemetry"].items() if v is not None})
        local_id = str(item.get("id") or item.get("asset_id") or ref.split(":", 1)[-1])
        nodes.append(
            AssetGraphNodeV1(
                ref=ref,
                kind=kind,  # type: ignore[arg-type]
                id=local_id,
                name=str(item.get("name") or local_id),
                status=str(item.get("status") or "ACTIVE"),
                asset_type=str(asset_type) if asset_type is not None else None,
                labels=labels,
            )
        )
        node_refs.add(ref)

    edges: list[AssetGraphEdgeV1] = []
    for idx, ed in enumerate(raw_edges):
        kind_val = str(ed.get("kind") or "")
        if kind_val not in _ACTIVE_EDGES:
            continue
        src = str(ed.get("src_ref") or ed.get("src_asset_ref") or "").strip()
        dst = str(ed.get("dst_ref") or ed.get("dst_asset_ref") or "").strip()
        if not src or not dst or (node_refs and (src not in node_refs or dst not in node_refs)):
            continue
        edges.append(
            AssetGraphEdgeV1(
                id=str(ed.get("id") or ed.get("edge_id") or f"e-{idx}"),
                kind=kind_val,  # type: ignore[arg-type]
                src_ref=src,
                dst_ref=dst,
                weight=max(1e-6, float(ed.get("weight", 1.0))),
                source="derived" if ed.get("source") == "derived" else "explicit",
            )
        )

    return AssetGraphSnapshotV1(
        graph_version=graph_version,
        generated_at=generated_at,
        nodes=nodes,
        edges=edges,
    )


class SnapshotBuilder:
    """Freezes LGTM telemetry and Asset Graph context into immutable R2/LocalFS snapshots."""

    def __init__(
        self,
        store: Store,
        *,
        metrics_client: MetricsQueryClient | None = None,
        logs_client: LogsQueryClient | None = None,
        traces_client: TracesQueryClient | None = None,
        events_client: EventsQueryClient | None = None,
        buffer_seconds: int = 120,
    ) -> None:
        self.store = store
        self.metrics_client = metrics_client
        self.logs_client = logs_client
        self.traces_client = traces_client
        self.events_client = events_client
        self.buffer_seconds = buffer_seconds

    def build_v1(
        self,
        req: InvestigationRequestV1,
        *,
        now_ms: int | None = None,
    ) -> tuple[IncidentSnapshotV1, str]:
        """Build Round-1 ``IncidentSnapshotV1`` across the 3 fixed lookback horizons."""
        t_true_start_ms = compute_t_true_start_ms(
            req.alerts,
            req.triggered_at,
            buffer_seconds=self.buffer_seconds,
            now_ms=now_ms,
        )
        horizons = compute_fixed_horizons(t_true_start_ms)
        asset_graph = _extract_asset_graph(req)
        prefix = f"snapshots/v1/{_safe_segment(req.incident_id)}/v1"
        snapshot_id = f"snap-{_safe_segment(req.incident_id)}-v1"

        return self._freeze_snapshot(
            snapshot_id=snapshot_id,
            snapshot_version=1,
            incident_id=req.incident_id,
            t_true_start_ms=t_true_start_ms,
            horizons=horizons,
            asset_graph=asset_graph,
            alerts=req.alerts,
            maintenance_windows=req.maintenance_windows,
            prefix=prefix,
            metrics_window=horizons.meso,
            macro_window=horizons.macro,
            logs_window=horizons.micro,
            traces_window=horizons.micro,
            events_window=horizons.meso,
        )

    def build_v2(
        self,
        base_snapshot: IncidentSnapshotV1,
        evidence_req: EvidenceRequestV1,
    ) -> tuple[IncidentSnapshotV1, str]:
        """Build immutable Round-2 ``IncidentSnapshotV1`` with fixed ``6h`` or ``24h`` expansion."""
        expanded = compute_expanded_horizon(
            base_snapshot.t_true_start_ms,
            evidence_req.requested_horizon,
        )
        horizons = base_snapshot.horizons.model_copy(update={"expanded": expanded})
        target_set = set(evidence_req.target_asset_refs)
        nodes = (
            [n for n in base_snapshot.asset_graph.nodes if n.ref in target_set]
            if target_set
            else base_snapshot.asset_graph.nodes
        )
        subgraph = base_snapshot.asset_graph.model_copy(update={"nodes": nodes})
        if not subgraph.nodes:
            subgraph = base_snapshot.asset_graph

        prefix = f"snapshots/v1/{_safe_segment(base_snapshot.incident_id)}/v2"
        snapshot_id = f"snap-{_safe_segment(base_snapshot.incident_id)}-v2"
        missing_set = set(evidence_req.missing_sources)

        return self._freeze_snapshot(
            snapshot_id=snapshot_id,
            snapshot_version=2,
            incident_id=base_snapshot.incident_id,
            t_true_start_ms=base_snapshot.t_true_start_ms,
            horizons=horizons,
            asset_graph=base_snapshot.asset_graph,
            alerts=base_snapshot.alerts,
            maintenance_windows=base_snapshot.maintenance_windows,
            prefix=prefix,
            query_nodes=subgraph.nodes,
            metrics_window=expanded if "metrics" in missing_set else horizons.meso,
            macro_window=horizons.macro,
            logs_window=expanded if "logs" in missing_set else horizons.micro,
            traces_window=expanded if "traces" in missing_set else horizons.micro,
            events_window=expanded if "events" in missing_set else horizons.meso,
        )

    def _freeze_snapshot(
        self,
        *,
        snapshot_id: str,
        snapshot_version: int,
        incident_id: str,
        t_true_start_ms: int,
        horizons: Any,
        asset_graph: AssetGraphSnapshotV1,
        alerts: list[dict[str, Any]],
        maintenance_windows: list[dict[str, Any]],
        prefix: str,
        metrics_window: Any,
        macro_window: Any,
        logs_window: Any,
        traces_window: Any,
        events_window: Any,
        query_nodes: list[AssetGraphNodeV1] | None = None,
    ) -> tuple[IncidentSnapshotV1, str]:
        nodes = query_nodes if query_nodes is not None else asset_graph.nodes
        source_queries: list[EvidenceRef] = []
        missing_sources: list[str] = []

        metrics_meso_uri = self._capture_metrics(
            f"{prefix}/metrics_meso.parquet", nodes, metrics_window, source_queries, missing_sources, "metrics_meso"
        )
        metrics_macro_uri = self._capture_metrics(
            f"{prefix}/metrics_macro_baseline.parquet",
            nodes,
            macro_window,
            source_queries,
            missing_sources,
            "metrics_macro_baseline",
        )
        logs_micro_uri = self._capture_logs(
            f"{prefix}/logs_micro.parquet", nodes, logs_window, source_queries, missing_sources
        )
        traces_micro_uri = self._capture_traces(
            f"{prefix}/traces_micro.parquet", nodes, traces_window, source_queries, missing_sources
        )
        events_uri = self._capture_events(
            f"{prefix}/change_events_meso.jsonl", nodes, events_window, source_queries, missing_sources
        )

        artifacts = SnapshotArtifactURIsV1(
            metrics_meso_uri=metrics_meso_uri,
            metrics_macro_baseline_uri=metrics_macro_uri,
            logs_micro_uri=logs_micro_uri,
            traces_micro_uri=traces_micro_uri,
            change_events_meso_uri=events_uri,
        )
        draft = IncidentSnapshotV1(
            snapshot_id=snapshot_id,
            snapshot_version=snapshot_version,  # type: ignore[arg-type]
            incident_id=incident_id,
            t_true_start_ms=t_true_start_ms,
            buffer_seconds=self.buffer_seconds,
            horizons=horizons,
            asset_graph=asset_graph,
            alerts=alerts,
            maintenance_windows=maintenance_windows,
            artifacts=artifacts,
            source_queries=source_queries,
            missing_sources=missing_sources,
            sha256="pending",
        )
        digest = compute_manifest_sha256(draft.model_dump(by_alias=True))
        final = draft.model_copy(update={"sha256": digest})
        manifest_path = f"{prefix}/manifest.json"
        self.store.write_atomic(
            manifest_path,
            json.dumps(final.model_dump(by_alias=True), indent=2, sort_keys=True).encode("utf-8"),
        )
        return final, manifest_path

    def _capture_metrics(
        self,
        rel_path: str,
        nodes: list[AssetGraphNodeV1],
        window: Any,
        source_queries: list[EvidenceRef],
        missing_sources: list[str],
        label: str,
    ) -> str | None:
        if self.metrics_client is None:
            missing_sources.append(label)
            return None
        try:
            rows, refs = self.metrics_client.fetch_metrics(nodes, window)
            source_queries.extend(refs)
            for item in getattr(self.metrics_client, "last_availability", []) or []:
                if getattr(item, "status", "present") != "present":
                    tag = f"metric_missing:{item.metric_name}"
                    if tag not in missing_sources:
                        missing_sources.append(tag)
            if not rows:
                missing_sources.append(label)
                return None
            payload = encode_parquet_bytes([r.to_dict() for r in rows], METRICS_SNAPSHOT_SCHEMA)
            self.store.write_atomic(rel_path, payload)
            return rel_path
        except Exception as exc:
            logger.warning("Snapshot capture failed for %s: %s: %s", label, type(exc).__name__, exc)
            missing_sources.append(label)
            return None

    def _capture_logs(
        self,
        rel_path: str,
        nodes: list[AssetGraphNodeV1],
        window: Any,
        source_queries: list[EvidenceRef],
        missing_sources: list[str],
    ) -> str | None:
        if self.logs_client is None:
            missing_sources.append("logs_micro")
            return None
        try:
            rows, refs = self.logs_client.fetch_logs(nodes, window)
            source_queries.extend(refs)
            if not rows:
                missing_sources.append("logs_micro")
                return None
            payload = encode_parquet_bytes([r.to_dict() for r in rows], LOGS_SNAPSHOT_SCHEMA)
            self.store.write_atomic(rel_path, payload)
            return rel_path
        except Exception as exc:
            logger.warning("Snapshot capture failed for logs_micro: %s: %s", type(exc).__name__, exc)
            missing_sources.append("logs_micro")
            return None

    def _capture_traces(
        self,
        rel_path: str,
        nodes: list[AssetGraphNodeV1],
        window: Any,
        source_queries: list[EvidenceRef],
        missing_sources: list[str],
    ) -> str | None:
        if self.traces_client is None:
            missing_sources.append("traces_micro")
            return None
        try:
            rows, refs = self.traces_client.fetch_traces(nodes, window)
            source_queries.extend(refs)
            if not rows:
                missing_sources.append("traces_micro")
                return None
            payload = encode_parquet_bytes([r.to_dict() for r in rows], TRACES_SNAPSHOT_SCHEMA)
            self.store.write_atomic(rel_path, payload)
            return rel_path
        except Exception as exc:
            logger.warning("Snapshot capture failed for traces_micro: %s: %s", type(exc).__name__, exc)
            missing_sources.append("traces_micro")
            return None

    def _capture_events(
        self,
        rel_path: str,
        nodes: list[AssetGraphNodeV1],
        window: Any,
        source_queries: list[EvidenceRef],
        missing_sources: list[str],
    ) -> str | None:
        if self.events_client is None:
            return None
        try:
            rows, refs = self.events_client.fetch_events(nodes, window)
            source_queries.extend(refs)
            if not rows:
                return None
            body = "\n".join(json.dumps(r.to_dict(), sort_keys=True) for r in rows) + "\n"
            self.store.write_atomic(rel_path, body.encode("utf-8"))
            return rel_path
        except Exception as exc:
            logger.warning("Snapshot capture failed for change_events_meso: %s: %s", type(exc).__name__, exc)
            missing_sources.append("change_events_meso")
            return None
