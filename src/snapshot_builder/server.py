"""Composition root wiring SnapshotBuilder (MinIO/R2 + LGTM), Mongo job store, and NATS feedback."""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from ai_runtime.app import create_app, execute_investigation_job
from ai_runtime.harness import CoreBackendReadOnlyClient
from ai_runtime.llm import create_llm_client_from_env
from contracts.v1 import DriftStorePort, InvestigationJobStorePort
from knowledge.embedder import create_embedder_from_env
from knowledge.feedback_consumer import (
    FeedbackFlywheelConsumer,
    InMemoryDriftStore,
    MongoDriftStore,
    subscribe_feedback_nats,
)
from knowledge.indexer import KnowledgeIndexer
from knowledge.retriever import KnowledgeRetriever
from snapshot_builder.job_store import InMemoryInvestigationJobStore, MongoInvestigationJobStore
from snapshot_builder.provider import default_snapshot_provider_from_env

logger = logging.getLogger(__name__)


def _build_job_store_from_env() -> InvestigationJobStorePort:
    mongo_uri = os.environ.get("MONGODB_URI", "").strip()
    if mongo_uri:
        try:
            db_name = os.environ.get("MONGODB_DB_NAME", "ar_imms_core").strip() or "ar_imms_core"
            store = MongoInvestigationJobStore(mongo_uri, db_name=db_name)
            logger.info("Initialized MongoInvestigationJobStore db=%s", db_name)
            return store
        except Exception as exc:
            logger.warning("Falling back to InMemoryInvestigationJobStore (mongo error): %s", exc)
    return InMemoryInvestigationJobStore()


def _build_drift_store_from_env() -> DriftStorePort:
    mongo_uri = os.environ.get("MONGODB_URI", "").strip()
    if mongo_uri:
        try:
            db_name = os.environ.get("MONGODB_DB_NAME", "ar_imms_core").strip() or "ar_imms_core"
            store = MongoDriftStore(mongo_uri, db_name=db_name)
            logger.info("Initialized MongoDriftStore db=%s", db_name)
            return store
        except Exception as exc:
            logger.warning("Falling back to InMemoryDriftStore (mongo error): %s", exc)
    return InMemoryDriftStore()


_SNAPSHOT_PROVIDER = default_snapshot_provider_from_env()
_JOB_STORE = _build_job_store_from_env()
_DRIFT_STORE = _build_drift_store_from_env()
_EMBEDDER = create_embedder_from_env()
_QDRANT_URL = os.environ.get("QDRANT_URL", "http://127.0.0.1:6333")
_RETRIEVER = KnowledgeRetriever(qdrant_url=_QDRANT_URL, embedder=_EMBEDDER)
_CORE_BASE_URL = (
    os.environ.get("CORE_BACKEND_URL", "").strip()
    or os.environ.get("CORE_CALLBACK_BASE_URL", "").strip()
)
_CORE_CLIENT = CoreBackendReadOnlyClient(_CORE_BASE_URL) if _CORE_BASE_URL else None


async def _job_recovery_loop(stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        try:
            active_llm = create_llm_client_from_env()
            job = await asyncio.to_thread(_JOB_STORE.claim_next, "recovery-worker")
            if job is not None:
                await asyncio.to_thread(
                    execute_investigation_job,
                    job,
                    job_store=_JOB_STORE,
                    snapshot_provider=_SNAPSHOT_PROVIDER,
                    retriever=_RETRIEVER,
                    llm=active_llm,
                )
                continue
        except Exception as exc:
            logger.warning("Investigation job recovery loop error: %s", exc)
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=5.0)
        except TimeoutError:
            pass


@asynccontextmanager
async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
    nats_url = os.environ.get("NATS_URL", "").strip()
    nc = None
    if nats_url:
        try:
            qdrant_url = os.environ.get("QDRANT_URL", "http://127.0.0.1:6333")
            consumer = FeedbackFlywheelConsumer(
                indexer=KnowledgeIndexer(qdrant_url=_QDRANT_URL, embedder=_EMBEDDER),
                collection=os.environ.get("QDRANT_INCIDENTS_COLLECTION", "incident_cases"),
                drift_store=_DRIFT_STORE,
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

    stop_event = asyncio.Event()
    recovery_task = asyncio.create_task(_job_recovery_loop(stop_event))
    try:
        yield
    finally:
        stop_event.set()
        recovery_task.cancel()
        try:
            await recovery_task
        except asyncio.CancelledError:
            pass
        if nc is not None:
            try:
                await nc.drain()
            except Exception:
                pass


app = create_app(
    snapshot_provider=_SNAPSHOT_PROVIDER,
    retriever=_RETRIEVER,
    job_store=_JOB_STORE,
    drift_store=_DRIFT_STORE,
    core_client=_CORE_CLIENT,
    lifespan=_lifespan,
)
