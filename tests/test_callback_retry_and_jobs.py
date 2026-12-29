"""Unit tests for callback retry backoff, early /fail reporting, and durable job store."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.error import HTTPError

import pytest
from fastapi.testclient import TestClient

from ai_runtime import app as app_mod
from ai_runtime.app import _post_callback, create_app, execute_investigation_job
from contracts.v1 import InvestigationJobV1
from snapshot_builder.job_store import InMemoryInvestigationJobStore


class _OkResp:
    status = 201

    def __enter__(self) -> _OkResp:
        return self

    def __exit__(self, *args: object) -> bool:
        return False


def test_post_callback_retries_transient_503_and_stops_on_400(monkeypatch: pytest.MonkeyPatch) -> None:
    attempts = 0
    sleeps: list[float] = []

    def _flaky(req: Any, timeout: float = 0) -> _OkResp:
        nonlocal attempts
        _ = (req, timeout)
        attempts += 1
        if attempts < 3:
            raise HTTPError("http://core/cb", 503, "busy", {}, None)  # type: ignore[arg-type]
        return _OkResp()

    monkeypatch.setattr(app_mod, "urlopen", _flaky)
    assert _post_callback("http://core/cb", {"ok": True}, max_attempts=4, base_delay_s=0.1, sleep_fn=sleeps.append) is True
    assert attempts == 3
    assert sleeps == [0.1, 0.2]

    attempts = 0
    sleeps.clear()

    def _bad(req: Any, timeout: float = 0) -> _OkResp:
        nonlocal attempts
        _ = (req, timeout)
        attempts += 1
        raise HTTPError("http://core/cb", 400, "bad payload", {}, None)  # type: ignore[arg-type]

    monkeypatch.setattr(app_mod, "urlopen", _bad)
    assert _post_callback("http://core/cb", {"ok": False}, max_attempts=4, sleep_fn=sleeps.append) is False
    assert attempts == 1
    assert sleeps == []


def test_durable_job_store_reclaims_expired_lease() -> None:
    store = InMemoryInvestigationJobStore()
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    job = InvestigationJobV1(
        job_id="inv-1",
        incident_id="inc-1",
        status="QUEUED",
        request_payload={"incident_id": "inc-1", "investigation_id": "inv-1"},
        created_at=now_iso,
        updated_at=now_iso,
    )
    store.enqueue(job)
    claimed = store.claim_next("w1", lease_seconds=60)
    assert claimed is not None and claimed.attempts == 1 and claimed.status == "RUNNING"

    # Simulate crashed worker whose lease expired.
    past = (datetime.now(timezone.utc) - timedelta(seconds=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    store._jobs["inv-1"] = claimed.model_copy(update={"lease_until": past})
    reclaimed = store.claim_next("w2", lease_seconds=60)
    assert reclaimed is not None and reclaimed.attempts == 2


def test_execute_job_reports_early_failure_callback(monkeypatch: pytest.MonkeyPatch) -> None:
    sent_urls: list[tuple[str, dict[str, Any]]] = []

    def _fake_urlopen(req: Any, timeout: float = 0) -> _OkResp:
        _ = timeout
        sent_urls.append((req.full_url, json.loads(req.data.decode("utf-8"))))
        return _OkResp()

    def _boom(*args: object, **kwargs: object) -> Any:
        raise RuntimeError("snapshot exploded")

    monkeypatch.setattr(app_mod, "urlopen", _fake_urlopen)
    monkeypatch.setattr(app_mod, "_execute_and_build", _boom)

    store = InMemoryInvestigationJobStore()
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    job = store.enqueue(
        InvestigationJobV1(
            job_id="inv-boom",
            incident_id="inc-boom",
            request_payload={"incident_id": "inc-boom", "investigation_id": "inv-boom"},
            callback_url="http://core:8080/api/v1/incidents/inc-boom/investigations",
            created_at=now_iso,
            updated_at=now_iso,
        )
    )
    claimed = store.claim_next("w1")
    assert claimed is not None
    execute_investigation_job(
        claimed,
        job_store=store,
        snapshot_provider=None,
        retriever=None,
        llm=None,
        sleep_fn=lambda _: None,
    )
    assert len(sent_urls) == 1
    assert sent_urls[0][0] == "http://core:8080/api/v1/incidents/inc-boom/investigations/inv-boom/fail"
    assert sent_urls[0][1]["failure_code"] == "AGENT_EXECUTION_ERROR"
    failed = store.get(job.job_id)
    assert failed is not None and failed.status == "FAILED"


def test_status_endpoint_and_async_accept(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SRE_AGENT_DISPATCH_TOKEN", "tok-123")
    monkeypatch.setattr(app_mod, "execute_investigation_job", lambda *a, **k: None)

    store = InMemoryInvestigationJobStore()
    client = TestClient(create_app(job_store=store))
    headers = {"Authorization": "Bearer tok-123"}

    resp = client.post(
        "/v1/investigations",
        headers=headers,
        json={
            "incident_id": "inc-42",
            "investigation_id": "inv-42",
            "callback_url": "http://core:8080/api/v1/incidents/inc-42/investigations",
        },
    )
    assert resp.status_code == 202
    status_resp = client.get("/v1/investigations/inv-42/status", headers=headers)
    assert status_resp.status_code == 200
    assert status_resp.json()["job_id"] == "inv-42"

    missing = client.get("/v1/investigations/nope/status", headers=headers)
    assert missing.status_code == 404
