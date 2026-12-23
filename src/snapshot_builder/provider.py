"""SnapshotProvider protocol and LocalFS/R2/MinIO + LGTM implementation."""

from __future__ import annotations

import os
from typing import Protocol

from contracts.v1 import EvidenceRequestV1, IncidentSnapshotV1, InvestigationRequestV1
from snapshot_builder.builder import SnapshotBuilder
from snapshot_builder.clients import (
    LokiReadOnlyClient,
    PrometheusReadOnlyClient,
    TempoReadOnlyClient,
)
from snapshot_builder.reader import SnapshotData, SnapshotReader
from storage.store import LocalFSStore, R2Config, R2Store, Store


class SnapshotProvider(Protocol):
    """Port used by ``ai_runtime`` to freeze and load immutable snapshots without importing ``storage``."""

    def build_v1(self, req: InvestigationRequestV1) -> tuple[IncidentSnapshotV1, SnapshotData]: ...

    def build_v2(
        self,
        base_snapshot: IncidentSnapshotV1,
        evidence_req: EvidenceRequestV1,
    ) -> tuple[IncidentSnapshotV1, SnapshotData]: ...


class StoreBackedSnapshotProvider:
    """Builds immutable v1/v2 snapshots over LGTM clients and reads them back via PyArrow."""

    def __init__(
        self,
        store: Store,
        *,
        prometheus_url: str | None = None,
        loki_url: str | None = None,
        tempo_url: str | None = None,
        builder: SnapshotBuilder | None = None,
    ) -> None:
        if builder is not None:
            self.builder = builder
        else:
            self.builder = SnapshotBuilder(
                store,
                metrics_client=PrometheusReadOnlyClient(prometheus_url) if prometheus_url else None,
                logs_client=LokiReadOnlyClient(loki_url) if loki_url else None,
                traces_client=TempoReadOnlyClient(tempo_url) if tempo_url else None,
            )
        self.reader = SnapshotReader(store)

    def build_v1(self, req: InvestigationRequestV1) -> tuple[IncidentSnapshotV1, SnapshotData]:
        """Freeze Round-1 snapshot and load verified Parquet/JSONL payloads."""
        _snap, manifest_path = self.builder.build_v1(req)
        loaded = self.reader.load_manifest(manifest_path)
        return loaded, self.reader.load_data(loaded)

    def build_v2(
        self,
        base_snapshot: IncidentSnapshotV1,
        evidence_req: EvidenceRequestV1,
    ) -> tuple[IncidentSnapshotV1, SnapshotData]:
        """Freeze Round-2 expanded snapshot and load verified payloads."""
        _snap, manifest_path = self.builder.build_v2(base_snapshot, evidence_req)
        loaded = self.reader.load_manifest(manifest_path)
        return loaded, self.reader.load_data(loaded)


def default_local_snapshot_provider(
    data_root: str = ".local-data",
    *,
    prometheus_url: str | None = None,
    loki_url: str | None = None,
    tempo_url: str | None = None,
) -> StoreBackedSnapshotProvider:
    """Construct a local-filesystem-backed snapshot provider for dev/runtime use."""
    return StoreBackedSnapshotProvider(
        LocalFSStore(data_root),
        prometheus_url=prometheus_url,
        loki_url=loki_url,
        tempo_url=tempo_url,
    )


def default_snapshot_provider_from_env() -> StoreBackedSnapshotProvider:
    """Select MinIO/R2 ``R2Store`` when configured via env, else fall back to ``LocalFSStore``."""
    mode = os.environ.get("SNAPSHOT_STORE_MODE", "").strip().lower()
    endpoint = os.environ.get("R2_ENDPOINT", "").strip()
    bucket = os.environ.get("R2_BUCKET", "").strip()
    prom = os.environ.get("PROMETHEUS_URL") or None
    loki = os.environ.get("LOKI_URL") or None
    tempo = os.environ.get("TEMPO_URL") or None

    if mode in {"r2", "s3"} or (endpoint and bucket):
        cfg = R2Config(
            endpoint=endpoint,
            bucket=bucket,
            access_key_id=os.environ.get("R2_ACCESS_KEY_ID", "").strip(),
            secret_access_key=os.environ.get("R2_SECRET_ACCESS_KEY", "").strip(),
            prefix=os.environ.get("R2_PREFIX", "").strip(),
        )
        return StoreBackedSnapshotProvider(
            R2Store(cfg),
            prometheus_url=prom,
            loki_url=loki,
            tempo_url=tempo,
        )

    return default_local_snapshot_provider(
        os.environ.get("DP_DATA_ROOT", ".local-data"),
        prometheus_url=prom,
        loki_url=loki,
        tempo_url=tempo,
    )
