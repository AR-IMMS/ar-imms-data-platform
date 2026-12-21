"""Composition root wiring SnapshotBuilder (MinIO/R2 + LGTM) and NATS feedback worker."""

from __future__ import annotations

import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from ai_runtime.app import create_app
from knowledge.feedback_consumer import FeedbackFlywheelConsumer, subscribe_feedback_nats
from knowledge.indexer import KnowledgeIndexer
from snapshot_builder.provider import default_snapshot_provider_from_env

logger = logging.getLogger(__name__)


@asynccontextmanager
async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
    nats_url = os.environ.get("NATS_URL", "").strip()
    nc = None
    if nats_url:
        try:
            qdrant_url = os.environ.get("QDRANT_URL", "http://127.0.0.1:6333")
            consumer = FeedbackFlywheelConsumer(
                indexer=KnowledgeIndexer(qdrant_url=qdrant_url),
                collection=os.environ.get("QDRANT_INCIDENTS_COLLECTION", "incident_cases"),
            )
            nc = await subscribe_feedback_nats(
                nats_url,
                consumer,
                durable_name=os.environ.get("NATS_FEEDBACK_DURABLE", "arimms-feedback-flywheel"),
                stream_name=os.environ.get("NATS_INCIDENT_STREAM", "INCIDENT_EVENTS"),
            )
            logger.info("Subscribed NATS feedback flywheel on %s", nats_url)
        except Exception as exc:
            logger.warning("NATS feedback subscriber disabled (connect failed): %s", exc)
    try:
        yield
    finally:
        if nc is not None:
            try:
                await nc.drain()
            except Exception:
                pass


app = create_app(
    snapshot_provider=default_snapshot_provider_from_env(),
    lifespan=_lifespan,
)
