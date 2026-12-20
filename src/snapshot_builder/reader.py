"""Immutable IncidentSnapshotV1 loader backed by PyArrow (zero DuckDB on hot path)."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from contracts.compat import parse_versioned
from contracts.v1 import IncidentSnapshotV1
from snapshot_builder.builder import compute_manifest_sha256
from snapshot_builder.schemas import decode_parquet_bytes
from storage.store import Store


@dataclass(frozen=True)
class SnapshotData:
    """In-memory telemetry payloads loaded from an IncidentSnapshotV1's artifact URIs."""

    metrics_meso: list[dict[str, Any]] = field(default_factory=list)
    metrics_macro_baseline: list[dict[str, Any]] = field(default_factory=list)
    logs_micro: list[dict[str, Any]] = field(default_factory=list)
    traces_micro: list[dict[str, Any]] = field(default_factory=list)
    change_events_meso: list[dict[str, Any]] = field(default_factory=list)


class SnapshotReader:
    """Reads and verifies immutable IncidentSnapshotV1 manifests and referenced artifacts."""

    def __init__(self, store: Store) -> None:
        self.store = store

    def load_manifest(self, manifest_rel_path: str) -> IncidentSnapshotV1:
        """Load a manifest JSON, verify its SHA-256 digest, and parse via compat registry."""
        raw = json.loads(self.store.read_bytes(manifest_rel_path).decode("utf-8"))
        expected = str(raw.get("sha256") or "")
        actual = compute_manifest_sha256(raw)
        if not expected or expected != actual:
            raise ValueError(
                f"Snapshot checksum mismatch at {manifest_rel_path!r}: expected={expected!r} actual={actual!r}"
            )
        parsed = parse_versioned("incident_snapshot", raw)
        assert isinstance(parsed, IncidentSnapshotV1)
        return parsed

    def load_data(self, snapshot: IncidentSnapshotV1) -> SnapshotData:
        """Load all referenced Parquet and JSONL artifacts via PyArrow/stdlib."""
        art = snapshot.artifacts
        metrics_meso = (
            decode_parquet_bytes(self.store.read_bytes(art.metrics_meso_uri))
            if art.metrics_meso_uri
            else []
        )
        metrics_macro = (
            decode_parquet_bytes(self.store.read_bytes(art.metrics_macro_baseline_uri))
            if art.metrics_macro_baseline_uri
            else []
        )
        logs_micro = (
            decode_parquet_bytes(self.store.read_bytes(art.logs_micro_uri))
            if art.logs_micro_uri
            else []
        )
        traces_micro = (
            decode_parquet_bytes(self.store.read_bytes(art.traces_micro_uri))
            if art.traces_micro_uri
            else []
        )
        change_events: list[dict[str, Any]] = []
        if art.change_events_meso_uri:
            text = self.store.read_bytes(art.change_events_meso_uri).decode("utf-8")
            change_events = [json.loads(line) for line in text.splitlines() if line.strip()]

        return SnapshotData(
            metrics_meso=metrics_meso,
            metrics_macro_baseline=metrics_macro,
            logs_micro=logs_micro,
            traces_micro=traces_micro,
            change_events_meso=change_events,
        )
