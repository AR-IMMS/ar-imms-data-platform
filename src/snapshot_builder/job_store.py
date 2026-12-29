"""Durable background investigation job stores (MongoDB + in-memory for tests)."""

from __future__ import annotations

import threading
from datetime import datetime, timedelta, timezone
from typing import Any

from contracts.v1 import InvestigationJobStorePort, InvestigationJobV1

DEFAULT_COLLECTION = "ai_investigation_jobs"
DEFAULT_TTL_SECONDS = 7 * 24 * 3600
CALLBACK_PENDING_LEASE_SECONDS = 240


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_iso(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


class InMemoryInvestigationJobStore(InvestigationJobStorePort):
    """Thread-safe in-memory ``InvestigationJobStorePort`` with lease recovery."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._jobs: dict[str, InvestigationJobV1] = {}

    def enqueue(self, job: InvestigationJobV1) -> InvestigationJobV1:
        with self._lock:
            existing = self._jobs.get(job.job_id)
            if existing is not None:
                return existing
            self._jobs[job.job_id] = job
            return job

    def _expire_exhausted_locked(self, now: datetime, now_iso: str) -> None:
        for job_id, job in list(self._jobs.items()):
            lease_dt = _parse_iso(job.lease_until)
            if (
                job.status in {"RUNNING", "CALLBACK_PENDING"}
                and lease_dt is not None
                and lease_dt <= now
                and job.attempts >= job.max_attempts
            ):
                self._jobs[job_id] = job.model_copy(
                    update={
                        "status": "FAILED",
                        "last_error": "Max attempts exhausted after lease expiration",
                        "lease_until": None,
                        "updated_at": now_iso,
                    }
                )

    def _try_claim_locked(
        self,
        job: InvestigationJobV1,
        now: datetime,
        now_iso: str,
        lease_iso: str,
    ) -> InvestigationJobV1 | None:
        lease_dt = _parse_iso(job.lease_until)
        reclaimable_running = (
            job.status == "RUNNING"
            and lease_dt is not None
            and lease_dt <= now
            and job.attempts < job.max_attempts
        )
        reclaimable_callback = (
            job.status == "CALLBACK_PENDING"
            and lease_dt is not None
            and lease_dt <= now
            and job.attempts < job.max_attempts
        )
        if reclaimable_callback:
            # Preserve CALLBACK_PENDING so worker retries delivery without re-running LLM.
            updated = job.model_copy(
                update={
                    "attempts": job.attempts + 1,
                    "updated_at": now_iso,
                    "lease_until": lease_iso,
                }
            )
            self._jobs[job.job_id] = updated
            return updated
        if job.status == "QUEUED" or reclaimable_running:
            updated = job.model_copy(
                update={
                    "status": "RUNNING",
                    "attempts": job.attempts + 1,
                    "updated_at": now_iso,
                    "lease_until": lease_iso,
                }
            )
            self._jobs[job.job_id] = updated
            return updated
        return None

    def claim_next(
        self,
        worker_id: str,
        *,
        lease_seconds: int = 120,
    ) -> InvestigationJobV1 | None:
        _ = worker_id
        now = _utcnow()
        lease_iso = _iso(now + timedelta(seconds=max(5, lease_seconds)))
        cb_lease_iso = _iso(now + timedelta(seconds=max(CALLBACK_PENDING_LEASE_SECONDS, lease_seconds)))
        now_iso = _iso(now)
        with self._lock:
            self._expire_exhausted_locked(now, now_iso)
            # Prioritize expired CALLBACK_PENDING jobs (compute already completed) to prevent starvation.
            for job in list(self._jobs.values()):
                if job.status == "CALLBACK_PENDING":
                    claimed = self._try_claim_locked(job, now, now_iso, cb_lease_iso)
                    if claimed is not None:
                        return claimed
            for job in list(self._jobs.values()):
                if job.status != "CALLBACK_PENDING":
                    claimed = self._try_claim_locked(job, now, now_iso, lease_iso)
                    if claimed is not None:
                        return claimed
        return None

    def claim_by_id(
        self,
        job_id: str,
        worker_id: str,
        *,
        lease_seconds: int = 120,
    ) -> InvestigationJobV1 | None:
        _ = worker_id
        now = _utcnow()
        now_iso = _iso(now)
        with self._lock:
            self._expire_exhausted_locked(now, now_iso)
            job = self._jobs.get(job_id)
            if job is None:
                return None
            eff_lease = (
                max(CALLBACK_PENDING_LEASE_SECONDS, lease_seconds)
                if job.status == "CALLBACK_PENDING"
                else max(5, lease_seconds)
            )
            lease_iso = _iso(now + timedelta(seconds=eff_lease))
            return self._try_claim_locked(job, now, now_iso, lease_iso)

    def mark_callback_pending(
        self,
        job_id: str,
        payload: dict[str, Any],
        *,
        expected_attempts: int | None = None,
    ) -> None:
        now = _utcnow()
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None or (expected_attempts is not None and job.attempts != expected_attempts):
                return
            self._jobs[job_id] = job.model_copy(
                update={
                    "status": "CALLBACK_PENDING",
                    "callback_payload": payload,
                    "lease_until": _iso(now + timedelta(seconds=CALLBACK_PENDING_LEASE_SECONDS)),
                    "updated_at": _iso(now),
                }
            )

    def mark_completed(
        self,
        job_id: str,
        *,
        expected_attempts: int | None = None,
    ) -> None:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None or (expected_attempts is not None and job.attempts != expected_attempts):
                return
            self._jobs[job_id] = job.model_copy(
                update={
                    "status": "COMPLETED",
                    "lease_until": None,
                    "last_error": None,
                    "updated_at": _iso(_utcnow()),
                }
            )

    def mark_failed(
        self,
        job_id: str,
        error: str,
        *,
        requeue: bool = False,
        expected_attempts: int | None = None,
    ) -> None:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None or (expected_attempts is not None and job.attempts != expected_attempts):
                return
            next_status = "QUEUED" if requeue and job.attempts < job.max_attempts else "FAILED"
            self._jobs[job_id] = job.model_copy(
                update={
                    "status": next_status,
                    "last_error": error[:1000],
                    "lease_until": None,
                    "updated_at": _iso(_utcnow()),
                }
            )

    def get(self, job_id: str) -> InvestigationJobV1 | None:
        with self._lock:
            return self._jobs.get(job_id)


class MongoInvestigationJobStore(InvestigationJobStorePort):
    """MongoDB-backed ``InvestigationJobStorePort`` using the existing AR-IMMS cluster."""

    def __init__(
        self,
        mongodb_uri: str,
        *,
        db_name: str = "ar_imms_core",
        collection_name: str = DEFAULT_COLLECTION,
        ttl_seconds: int = DEFAULT_TTL_SECONDS,
        client: Any | None = None,
    ) -> None:
        if client is None:
            from pymongo import MongoClient  # lazy optional runtime dependency

            client = MongoClient(mongodb_uri, serverSelectionTimeoutMS=5000)
        self._client = client
        self._col = client[db_name][collection_name]
        self._col.create_index("job_id", unique=True)
        self._col.create_index([("status", 1), ("lease_until", 1)])
        self._col.create_index("created_at_dt", expireAfterSeconds=ttl_seconds)

    def _to_model(self, doc: dict[str, Any] | None) -> InvestigationJobV1 | None:
        if not doc:
            return None
        clean = {k: v for k, v in doc.items() if k not in {"_id", "created_at_dt", "worker_id"}}
        return InvestigationJobV1.model_validate(clean)

    def enqueue(self, job: InvestigationJobV1) -> InvestigationJobV1:
        now_dt = _utcnow()
        doc = {**job.model_dump(), "created_at_dt": now_dt}
        self._col.update_one({"job_id": job.job_id}, {"$setOnInsert": doc}, upsert=True)
        stored = self._col.find_one({"job_id": job.job_id})
        return self._to_model(stored) or job

    def _claim_matching(
        self,
        base_filter: dict[str, Any],
        worker_id: str,
        *,
        lease_seconds: int = 120,
    ) -> InvestigationJobV1 | None:
        from pymongo import ReturnDocument

        now = _utcnow()
        now_iso = _iso(now)
        lease_iso = _iso(now + timedelta(seconds=max(5, lease_seconds)))
        cb_lease_iso = _iso(now + timedelta(seconds=max(CALLBACK_PENDING_LEASE_SECONDS, lease_seconds)))

        # Fail expired jobs that have exhausted max_attempts so they never remain stuck.
        self._col.update_many(
            {
                **base_filter,
                "status": {"$in": ["RUNNING", "CALLBACK_PENDING"]},
                "lease_until": {"$lte": now_iso},
                "$expr": {"$gte": ["$attempts", "$max_attempts"]},
            },
            {
                "$set": {
                    "status": "FAILED",
                    "last_error": "Max attempts exhausted after lease expiration",
                    "lease_until": None,
                    "updated_at": now_iso,
                }
            },
        )

        # Prioritize expired CALLBACK_PENDING jobs (compute already done) to prevent starvation.
        cb_filter = {
            **base_filter,
            "status": "CALLBACK_PENDING",
            "lease_until": {"$lte": now_iso},
            "$expr": {"$lt": ["$attempts", "$max_attempts"]},
        }
        cb_doc = self._col.find_one_and_update(
            cb_filter,
            {
                "$set": {
                    "worker_id": worker_id,
                    "lease_until": cb_lease_iso,
                    "updated_at": now_iso,
                },
                "$inc": {"attempts": 1},
            },
            sort=[("created_at", 1)],
            return_document=ReturnDocument.AFTER,
        )
        if cb_doc is not None:
            return self._to_model(cb_doc)

        run_filter = {
            **base_filter,
            "$or": [
                {"status": "QUEUED"},
                {
                    "status": "RUNNING",
                    "lease_until": {"$lte": now_iso},
                    "$expr": {"$lt": ["$attempts", "$max_attempts"]},
                },
            ],
        }
        doc = self._col.find_one_and_update(
            run_filter,
            {
                "$set": {
                    "status": "RUNNING",
                    "worker_id": worker_id,
                    "lease_until": lease_iso,
                    "updated_at": now_iso,
                },
                "$inc": {"attempts": 1},
            },
            sort=[("created_at", 1)],
            return_document=ReturnDocument.AFTER,
        )
        return self._to_model(doc)

    def claim_next(
        self,
        worker_id: str,
        *,
        lease_seconds: int = 120,
    ) -> InvestigationJobV1 | None:
        return self._claim_matching({}, worker_id, lease_seconds=lease_seconds)

    def claim_by_id(
        self,
        job_id: str,
        worker_id: str,
        *,
        lease_seconds: int = 120,
    ) -> InvestigationJobV1 | None:
        return self._claim_matching({"job_id": job_id}, worker_id, lease_seconds=lease_seconds)

    def mark_callback_pending(
        self,
        job_id: str,
        payload: dict[str, Any],
        *,
        expected_attempts: int | None = None,
    ) -> None:
        now = _utcnow()
        filt: dict[str, Any] = {"job_id": job_id}
        if expected_attempts is not None:
            filt["attempts"] = expected_attempts
        self._col.update_one(
            filt,
            {
                "$set": {
                    "status": "CALLBACK_PENDING",
                    "callback_payload": payload,
                    "lease_until": _iso(now + timedelta(seconds=CALLBACK_PENDING_LEASE_SECONDS)),
                    "updated_at": _iso(now),
                }
            },
        )

    def mark_completed(
        self,
        job_id: str,
        *,
        expected_attempts: int | None = None,
    ) -> None:
        filt: dict[str, Any] = {"job_id": job_id}
        if expected_attempts is not None:
            filt["attempts"] = expected_attempts
        self._col.update_one(
            filt,
            {
                "$set": {
                    "status": "COMPLETED",
                    "lease_until": None,
                    "last_error": None,
                    "updated_at": _iso(_utcnow()),
                }
            },
        )

    def mark_failed(
        self,
        job_id: str,
        error: str,
        *,
        requeue: bool = False,
        expected_attempts: int | None = None,
    ) -> None:
        now_iso = _iso(_utcnow())
        filt: dict[str, Any] = {"job_id": job_id}
        if expected_attempts is not None:
            filt["attempts"] = expected_attempts
        if requeue:
            doc = self._col.find_one(filt)
            if doc and int(doc.get("attempts", 0)) < int(doc.get("max_attempts", 3)):
                self._col.update_one(
                    filt,
                    {
                        "$set": {
                            "status": "QUEUED",
                            "last_error": error[:1000],
                            "lease_until": None,
                            "updated_at": now_iso,
                        }
                    },
                )
                return
        self._col.update_one(
            filt,
            {
                "$set": {
                    "status": "FAILED",
                    "last_error": error[:1000],
                    "lease_until": None,
                    "updated_at": now_iso,
                }
            },
        )

    def get(self, job_id: str) -> InvestigationJobV1 | None:
        return self._to_model(self._col.find_one({"job_id": job_id}))
