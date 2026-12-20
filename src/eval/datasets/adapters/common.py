"""Shared writer producing immutable IncidentSnapshotV1 + isolated GoldenCaseGroundTruthV1."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from contracts.v1 import (
    AssetGraphEdgeV1,
    AssetGraphNodeV1,
    AssetGraphSnapshotV1,
    GoldenCaseGroundTruthV1,
    IncidentSnapshotV1,
    SnapshotArtifactURIsV1,
)
from snapshot_builder.builder import compute_manifest_sha256
from snapshot_builder.horizons import compute_fixed_horizons
from snapshot_builder.schemas import (
    LOGS_SNAPSHOT_SCHEMA,
    METRICS_SNAPSHOT_SCHEMA,
    TRACES_SNAPSHOT_SCHEMA,
    encode_parquet_bytes,
)
from storage.store import Store

ACTIVE_EDGES = frozenset({"contains", "runs_on", "depends_on", "cooled_by"})
DEFAULT_ENRICHMENT_PATH = Path("definitions/topology_enrichment.yaml")


@dataclass(frozen=True)
class GoldenCaseRef:
    """Pointer tying a frozen snapshot manifest URI to its isolated ground-truth URI."""

    snapshot_id: str
    incident_id: str
    dataset: str
    manifest_uri: str
    ground_truth_uri: str


def load_topology_enrichment(path: Path | None = None) -> dict[str, Any]:
    """Load and validate ``definitions/topology_enrichment.yaml`` (zero PDU/powered_by)."""
    cfg_path = path or DEFAULT_ENRICHMENT_PATH
    data = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"Invalid topology enrichment YAML: {cfg_path}")
    edges = set(data.get("allowed_edges") or [])
    if not edges.issubset(ACTIVE_EDGES):
        raise ValueError(f"Disallowed edge kinds in {cfg_path}: {edges - ACTIVE_EDGES}")
    return data


def build_base_hierarchy_graph(
    *,
    graph_version: str,
    site_ref: str,
    room_ref: str,
    rack_ref: str,
    cooling_ref: str,
    hosts: list[tuple[str, str]],
    workloads: list[tuple[str, str, str]],
    depends_on: list[tuple[str, str]] | None = None,
) -> AssetGraphSnapshotV1:
    """Construct a strict 4-edge AssetGraphSnapshotV1 without PDU or ``powered_by`` edges."""
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    nodes: list[AssetGraphNodeV1] = [
        AssetGraphNodeV1(
            ref=site_ref, kind="site", id=site_ref.split(":", 1)[-1], name=site_ref
        ),
        AssetGraphNodeV1(
            ref=room_ref, kind="room", id=room_ref.split(":", 1)[-1], name=room_ref
        ),
        AssetGraphNodeV1(
            ref=rack_ref, kind="rack", id=rack_ref.split(":", 1)[-1], name=rack_ref
        ),
        AssetGraphNodeV1(
            ref=cooling_ref,
            kind="asset",
            id=cooling_ref.split(":", 1)[-1],
            name=cooling_ref,
            asset_type="COOLING",
        ),
    ]
    edges: list[AssetGraphEdgeV1] = [
        AssetGraphEdgeV1(id="e-site-room", kind="contains", src_ref=site_ref, dst_ref=room_ref),
        AssetGraphEdgeV1(id="e-room-rack", kind="contains", src_ref=room_ref, dst_ref=rack_ref),
        AssetGraphEdgeV1(
            id="e-rack-cooling", kind="cooled_by", src_ref=rack_ref, dst_ref=cooling_ref
        ),
    ]
    for host_ref, host_name in hosts:
        hid = host_ref.split(":", 1)[-1]
        nodes.append(
            AssetGraphNodeV1(
                ref=host_ref,
                kind="asset",
                id=hid,
                name=host_name,
                asset_type="SERVER",
                labels={"node_id": hid},
            )
        )
        edges.append(
            AssetGraphEdgeV1(
                id=f"e-rack-{hid}", kind="contains", src_ref=rack_ref, dst_ref=host_ref
            )
        )
    for wl_ref, wl_name, host_ref in workloads:
        wid = wl_ref.split(":", 1)[-1]
        nodes.append(AssetGraphNodeV1(ref=wl_ref, kind="workload", id=wid, name=wl_name))
        edges.append(
            AssetGraphEdgeV1(
                id=f"e-run-{wid}", kind="runs_on", src_ref=wl_ref, dst_ref=host_ref
            )
        )
    for idx, (src_ref, dst_ref) in enumerate(depends_on or []):
        edges.append(
            AssetGraphEdgeV1(
                id=f"e-dep-{idx}", kind="depends_on", src_ref=src_ref, dst_ref=dst_ref
            )
        )
    return AssetGraphSnapshotV1(
        graph_version=graph_version,
        generated_at=now_iso,
        nodes=nodes,
        edges=edges,
    )


def write_golden_snapshot(
    store: Store,
    *,
    dataset: str,
    snapshot_id: str,
    incident_id: str,
    t_true_start_ms: int,
    asset_graph: AssetGraphSnapshotV1,
    metrics_meso: list[dict[str, Any]],
    metrics_macro_baseline: list[dict[str, Any]],
    logs_micro: list[dict[str, Any]] | None = None,
    traces_micro: list[dict[str, Any]] | None = None,
    change_events_meso: list[dict[str, Any]] | None = None,
    ground_truth: GoldenCaseGroundTruthV1,
    alerts: list[dict[str, Any]] | None = None,
    missing_sources: list[str] | None = None,
) -> GoldenCaseRef:
    """Persist an immutable ``IncidentSnapshotV1`` + isolated ``GoldenCaseGroundTruthV1``."""
    base_dir = f"snapshots/v1/{incident_id}/v1"
    artifacts = SnapshotArtifactURIsV1()

    if metrics_meso:
        uri = f"{base_dir}/metrics_meso.parquet"
        store.write_atomic(uri, encode_parquet_bytes(metrics_meso, METRICS_SNAPSHOT_SCHEMA))
        artifacts.metrics_meso_uri = uri
    if metrics_macro_baseline:
        uri = f"{base_dir}/metrics_macro_baseline.parquet"
        store.write_atomic(
            uri, encode_parquet_bytes(metrics_macro_baseline, METRICS_SNAPSHOT_SCHEMA)
        )
        artifacts.metrics_macro_baseline_uri = uri
    if logs_micro:
        uri = f"{base_dir}/logs_micro.parquet"
        store.write_atomic(uri, encode_parquet_bytes(logs_micro, LOGS_SNAPSHOT_SCHEMA))
        artifacts.logs_micro_uri = uri
    if traces_micro:
        uri = f"{base_dir}/traces_micro.parquet"
        store.write_atomic(uri, encode_parquet_bytes(traces_micro, TRACES_SNAPSHOT_SCHEMA))
        artifacts.traces_micro_uri = uri
    if change_events_meso:
        uri = f"{base_dir}/change_events_meso.jsonl"
        payload = "\n".join(json.dumps(e, sort_keys=True) for e in change_events_meso) + "\n"
        store.write_atomic(uri, payload.encode("utf-8"))
        artifacts.change_events_meso_uri = uri

    horizons = compute_fixed_horizons(t_true_start_ms)
    draft = IncidentSnapshotV1(
        snapshot_id=snapshot_id,
        snapshot_version=1,
        incident_id=incident_id,
        t_true_start_ms=t_true_start_ms,
        buffer_seconds=120,
        horizons=horizons,
        asset_graph=asset_graph,
        alerts=alerts or [],
        artifacts=artifacts,
        missing_sources=missing_sources or [],
        sha256="pending",
    )
    digest = compute_manifest_sha256(draft.model_dump(by_alias=True))
    manifest = draft.model_copy(update={"sha256": digest})
    manifest_uri = f"{base_dir}/manifest.json"
    store.write_atomic(
        manifest_uri,
        json.dumps(manifest.model_dump(by_alias=True), indent=2, sort_keys=True).encode("utf-8"),
    )

    gt_uri = f"golden/v1/{snapshot_id}/ground_truth.json"
    store.write_atomic(
        gt_uri,
        json.dumps(ground_truth.model_dump(by_alias=True), indent=2, sort_keys=True).encode(
            "utf-8"
        ),
    )
    return GoldenCaseRef(
        snapshot_id=snapshot_id,
        incident_id=incident_id,
        dataset=dataset,
        manifest_uri=manifest_uri,
        ground_truth_uri=gt_uri,
    )
