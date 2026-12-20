"""Composition root wiring SnapshotBuilder (R2/LocalFS + LGTM) into ai_runtime FastAPI."""

from __future__ import annotations

import os

from ai_runtime.app import create_app
from snapshot_builder.provider import default_local_snapshot_provider

app = create_app(
    snapshot_provider=default_local_snapshot_provider(
        os.environ.get("DP_DATA_ROOT", ".local-data"),
        prometheus_url=os.environ.get("PROMETHEUS_URL") or None,
        loki_url=os.environ.get("LOKI_URL") or None,
        tempo_url=os.environ.get("TEMPO_URL") or None,
    )
)
