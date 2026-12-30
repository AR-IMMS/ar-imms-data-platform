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
    monkeypatch.setenv("CORE_CALLBACK_BASE_URL", "http://core:8080")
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


def test_claim_by_id_callback_pending_recovery_and_ssrf_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = InMemoryInvestigationJobStore()
    j1 = store.enqueue(
        InvestigationJobV1(
            job_id="inv-a",
            incident_id="inc-a",
            status="QUEUED",
            request_payload={"incident_id": "inc-a", "investigation_id": "inv-a"},
            callback_url="http://core:8080/api/v1/incidents/inc-a/investigations",
            created_at="2026-12-30T00:00:00Z",
            updated_at="2026-12-30T00:00:00Z",
        )
    )
    j2 = store.enqueue(
        InvestigationJobV1(
            job_id="inv-b",
            incident_id="inc-b",
            status="QUEUED",
            request_payload={"incident_id": "inc-b", "investigation_id": "inv-b"},
            callback_url="http://core:8080/api/v1/incidents/inc-b/investigations",
            created_at="2026-12-30T00:00:01Z",
            updated_at="2026-12-30T00:00:01Z",
        )
    )
    claimed_b = store.claim_by_id(j2.job_id, "w1")
    assert claimed_b is not None and claimed_b.job_id == "inv-b"
    assert store.claim_by_id(j2.job_id, "w2") is None

    # Expired CALLBACK_PENDING keeps status CALLBACK_PENDING when reclaimed.
    store.mark_callback_pending(j2.job_id, {"hello": "world"})
    with store._lock:
        store._jobs[j2.job_id] = store._jobs[j2.job_id].model_copy(
            update={"lease_until": "2020-01-01T00:00:00Z"}
        )
    assert store.claim_by_id(j1.job_id, "w1") is not None
    reclaimed = store.claim_next("recovery-worker")
    assert reclaimed is not None and reclaimed.job_id == "inv-b"
    assert reclaimed.status == "CALLBACK_PENDING"
    assert reclaimed.callback_payload == {"hello": "world"}

    # Callback URL SSRF guard rejects origins outside CORE_CALLBACK_BASE_URL.
    monkeypatch.setenv("SRE_AGENT_DISPATCH_TOKEN", "tok-123")
    monkeypatch.setenv("CORE_CALLBACK_BASE_URL", "http://core:8080")
    client = TestClient(create_app(job_store=store))
    bad = client.post(
        "/v1/investigations",
        headers={"Authorization": "Bearer tok-123"},
        json={
            "incident_id": "inc-ssrf",
            "investigation_id": "inv-ssrf",
            "callback_url": "http://169.254.169.254/latest/meta-data",
        },
    )
    assert bad.status_code == 400
    bad_chat = client.post(
        "/v1/chat",
        headers={"Authorization": "Bearer tok-123"},
        json={
            "run_id": "r-ssrf",
            "session_id": "s-ssrf",
            "message": "check node-a",
            "event_callback_url": "http://evil.example/steal-token",
        },
    )
    assert bad_chat.status_code == 400

    # Malformed port, port 0, userinfo, and missing CORE_CALLBACK_BASE_URL must all return 400.
    for bad_url in (
        "http://core:99999/api/v1/incidents",
        "http://core:0/api/v1/incidents",
        "http://user:pass@core:8080/api/v1/incidents",
        "http://[::1/api/v1/incidents",
    ):
        r = client.post(
            "/v1/investigations",
            headers={"Authorization": "Bearer tok-123"},
            json={"incident_id": "inc-bad", "investigation_id": "inv-bad", "callback_url": bad_url},
        )
        assert r.status_code == 400, f"expected 400 for {bad_url}"

    monkeypatch.delenv("CORE_CALLBACK_BASE_URL", raising=False)
    monkeypatch.delenv("SRE_AGENT_ALLOW_UNAUTHENTICATED_DEV", raising=False)
    r_missing_base = client.post(
        "/v1/investigations",
        headers={"Authorization": "Bearer tok-123"},
        json={
            "incident_id": "inc-no-base",
            "investigation_id": "inv-no-base",
            "callback_url": "http://core:8080/api/v1/incidents",
        },
    )
    assert r_missing_base.status_code == 400

    # Verify exhausted expired jobs transition to FAILED and fencing prevents zombie overwrites.
    fenced_store = InMemoryInvestigationJobStore()
    fenced_store.enqueue(
        InvestigationJobV1(
            job_id="inv-fence",
            incident_id="inc-fence",
            status="QUEUED",
            max_attempts=1,
            request_payload={"incident_id": "inc-fence", "investigation_id": "inv-fence"},
            created_at="2026-12-30T00:00:00Z",
            updated_at="2026-12-30T00:00:00Z",
        )
    )
    first_claim = fenced_store.claim_by_id("inv-fence", "w1")
    assert first_claim is not None and first_claim.attempts == 1
    fenced_store.mark_completed("inv-fence", expected_attempts=99)
    still_running = fenced_store.get("inv-fence")
    assert still_running is not None and still_running.status == "RUNNING"
    with fenced_store._lock:
        fenced_store._jobs["inv-fence"] = still_running.model_copy(
            update={"lease_until": "2020-01-01T00:00:00Z"}
        )
    assert fenced_store.claim_next("recovery-worker") is None
    exhausted = fenced_store.get("inv-fence")
    assert exhausted is not None and exhausted.status == "FAILED"
