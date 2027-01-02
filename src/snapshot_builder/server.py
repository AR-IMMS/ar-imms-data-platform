"""Composition root wiring SnapshotBuilder (MinIO/R2 + LGTM), Mongo job store, and NATS feedback."""

from __future__ import annotations

import asyncio
import logging
import math
import os
import time
from collections import defaultdict
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI

from ai_runtime.app import create_app, execute_investigation_job
from ai_runtime.harness import (
    CoreBackendReadOnlyClient,
    ToolRegistry,
    build_default_sre_tool_registry,
)
from ai_runtime.llm import create_llm_client_from_env
from ai_runtime.web_search import (
    WebSearchProviderPort,
    create_web_search_provider_from_env,
)
from contracts.common import EvidenceRef
from contracts.v1 import (
    AssetGraphNodeV1,
    DriftStorePort,
    HorizonWindowV1,
    InvestigationJobStorePort,
)
from knowledge.embedder import HybridEmbedder, create_embedder_from_env
from knowledge.feedback_consumer import (
    FeedbackFlywheelConsumer,
    InMemoryDriftStore,
    MongoDriftStore,
    build_incident_context_resolver,
    subscribe_feedback_nats,
)
from knowledge.indexer import KnowledgeIndexer
from knowledge.retriever import KnowledgeRetriever
from snapshot_builder.job_store import InMemoryInvestigationJobStore, MongoInvestigationJobStore
from snapshot_builder.provider import StoreBackedSnapshotProvider, default_snapshot_provider_from_env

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


def _make_asset_node(asset_ref: str) -> AssetGraphNodeV1:
    local_id = asset_ref.split(":", 1)[-1] if ":" in asset_ref else asset_ref
    return AssetGraphNodeV1(
        ref=asset_ref,
        kind="asset",
        id=local_id,
        name=local_id,
        labels={"node_id": local_id, "ar_imms.node_id": local_id},
    )


def _make_window(window_minutes: int, *, step_s: int | None = None) -> HorizonWindowV1:
    end_ms = int(time.time() * 1000)
    start_ms = max(0, end_ms - max(1, window_minutes) * 60_000)
    return HorizonWindowV1(start_ms=start_ms, end_ms=end_ms, step_s=step_s)


def _build_tool_registry_from_env(
    snapshot_provider: StoreBackedSnapshotProvider,
    retriever: KnowledgeRetriever | None,
    core_client: CoreBackendReadOnlyClient | None,
    web_search_provider: WebSearchProviderPort | None = None,
) -> ToolRegistry:
    """Wire LGTM read-only clients into the default SRE harness ToolRegistry."""
    builder = snapshot_provider.builder
    metrics_client = getattr(builder, "metrics_client", None)
    logs_client = getattr(builder, "logs_client", None)
    traces_client = getattr(builder, "traces_client", None)

    metrics_query_fn: Callable[[list[str], list[str] | None, int], tuple[dict[str, Any], list[str], list[EvidenceRef]]] | None = None
    if metrics_client is not None:
        def _query_metrics(
            asset_refs: list[str],
            groups: list[str] | None,
            window_minutes: int,
        ) -> tuple[dict[str, Any], list[str], list[EvidenceRef]]:
            nodes = [_make_asset_node(ref) for ref in asset_refs if ref.strip()]
            window = _make_window(window_minutes, step_s=60)
            if hasattr(metrics_client, "fetch_metrics_with_availability"):
                rows, refs, avail = metrics_client.fetch_metrics_with_availability(
                    nodes, window, groups=groups
                )
            else:
                rows, refs = metrics_client.fetch_metrics(nodes, window)
                avail = []
            grouped: dict[str, list[tuple[int, float]]] = defaultdict(list)
            for row in rows:
                val = float(row.value)
                if math.isfinite(val):
                    grouped[f"{row.asset_ref}|{row.metric_name}"].append((row.ts_ms, val))
            series_summary: dict[str, dict[str, float | int]] = {}
            for key, points in grouped.items():
                points.sort(key=lambda item: item[0])
                vals = [v for _, v in points]
                if not vals:
                    continue
                series_summary[key] = {
                    "count": len(vals),
                    "latest": round(vals[-1], 4),
                    "avg": round(sum(vals) / len(vals), 4),
                    "max": round(max(vals), 4),
                }
            missing = [
                a.metric_name
                for a in avail
                if a.status in {"missing_no_series", "query_error"}
            ]
            return {"window_minutes": window_minutes, "series": series_summary}, missing, refs

        metrics_query_fn = _query_metrics

    logs_query_fn: Callable[[str, str | None, int, int], tuple[list[dict[str, Any]], list[EvidenceRef]]] | None = None
    if logs_client is not None:
        def _query_logs(
            asset_ref: str,
            service: str | None,
            window_minutes: int,
            limit: int,
        ) -> tuple[list[dict[str, Any]], list[EvidenceRef]]:
            nodes = [_make_asset_node(asset_ref)] if asset_ref.strip() else []
            rows, refs = logs_client.fetch_logs(nodes, _make_window(window_minutes))
            if service:
                svc_l = service.lower()
                rows = [r for r in rows if svc_l in (r.service or "").lower()]
            return [r.to_dict() for r in rows[-max(1, limit):]], refs

        logs_query_fn = _query_logs

    traces_query_fn: Callable[[str, int, bool, int], tuple[list[dict[str, Any]], list[EvidenceRef]]] | None = None
    if traces_client is not None:
        def _query_traces(
            service: str,
            window_minutes: int,
            only_errors: bool,
            limit: int,
        ) -> tuple[list[dict[str, Any]], list[EvidenceRef]]:
            node = AssetGraphNodeV1(
                ref=f"workload:{service}",
                kind="workload",
                id=service,
                name=service,
                labels={"service_name": service, "service": service},
            )
            rows, refs = traces_client.fetch_traces([node], _make_window(window_minutes))
            if only_errors:
                rows = [
                    r for r in rows
                    if "ERROR" in (r.status_code or "").upper() or r.http_status >= 500
                ]
            return [r.to_dict() for r in rows[:max(1, limit)]], refs

        traces_query_fn = _query_traces

    return build_default_sre_tool_registry(
        core_client=core_client,
        retriever=retriever,
        metrics_query_fn=metrics_query_fn,
        logs_query_fn=logs_query_fn,
        traces_query_fn=traces_query_fn,
        web_search_provider=web_search_provider,
    )


def _seed_runbooks_if_configured(
    *,
    qdrant_url: str,
    embedder: HybridEmbedder,
    indexer_factory: Callable[..., KnowledgeIndexer] = KnowledgeIndexer,
    sleep_fn: Callable[[float], None] = time.sleep,
    max_attempts: int = 3,
    retry_delay_s: float = 5.0,
) -> int:
    """Idempotently sync bundled runbooks into Qdrant when enabled via env vars."""
    auto_seed = os.environ.get("QDRANT_AUTO_SEED_RUNBOOKS", "").strip().lower() in {
        "1",
        "true",
        "yes",
    }
    seed_dir_raw = os.environ.get("QDRANT_SEED_RUNBOOKS_DIR", "").strip()
    if not seed_dir_raw and auto_seed:
        default_dir = Path("/app/definitions/runbooks")
        if default_dir.is_dir():
            seed_dir_raw = str(default_dir)
    if not seed_dir_raw:
        return 0
    seed_dir = Path(seed_dir_raw)
    if not seed_dir.is_dir():
        logger.warning("Qdrant runbook seed dir not found: %s", seed_dir)
        return 0

    collection = os.environ.get("QDRANT_RUNBOOKS_COLLECTION", "runbooks").strip() or "runbooks"
    for attempt in range(1, max(1, max_attempts) + 1):
        try:
            indexer = indexer_factory(qdrant_url=qdrant_url, embedder=embedder)
            stats = indexer.sync_runbooks_dir(seed_dir, collection=collection)
            logger.info(
                "Qdrant runbook sync complete collection=%s scanned=%d updated=%d skipped=%d deleted=%d upserted=%d",
                stats.collection,
                stats.docs_scanned,
                stats.docs_updated,
                stats.docs_skipped_unchanged,
                stats.stale_points_deleted,
                stats.upserted_points,
            )
            return stats.upserted_points
        except Exception as exc:
            logger.warning(
                "Qdrant runbook sync failed attempt=%d/%d dir=%s error=%s: %s",
                attempt,
                max_attempts,
                seed_dir,
                type(exc).__name__,
                exc,
            )
            if attempt < max_attempts:
                sleep_fn(retry_delay_s)
    return 0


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
_WEB_SEARCH_PROVIDER = create_web_search_provider_from_env()
_TOOL_REGISTRY = _build_tool_registry_from_env(
    _SNAPSHOT_PROVIDER,
    _RETRIEVER,
    _CORE_CLIENT,
    web_search_provider=_WEB_SEARCH_PROVIDER,
)


async def _job_recovery_loop(stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        try:
            job = await asyncio.to_thread(_JOB_STORE.claim_next, "recovery-worker")
            if job is not None:
                active_llm = create_llm_client_from_env()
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
            consumer = FeedbackFlywheelConsumer(
                indexer=KnowledgeIndexer(qdrant_url=_QDRANT_URL, embedder=_EMBEDDER),
                collection=os.environ.get("QDRANT_INCIDENTS_COLLECTION", "incident_cases"),
                context_resolver=(
                    build_incident_context_resolver(
                        _CORE_CLIENT,
                        env=os.environ.get("ARIMMS_ENV", "prod"),
                    )
                    if _CORE_CLIENT is not None
                    else None
                ),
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
    seed_task = asyncio.create_task(
        asyncio.to_thread(
            _seed_runbooks_if_configured,
            qdrant_url=_QDRANT_URL,
            embedder=_EMBEDDER,
        )
    )
    try:
        yield
    finally:
        stop_event.set()
        for task in (recovery_task, seed_task):
            task.cancel()
            try:
                await task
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
    tool_registry=_TOOL_REGISTRY,
    web_search_provider=_WEB_SEARCH_PROVIDER,
    lifespan=_lifespan,
)
