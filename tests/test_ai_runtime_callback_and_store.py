"""Offline tests for async core-backend callback, dispatch token guard, and MinIO/R2 store selection."""

from __future__ import annotations

from fastapi.testclient import TestClient

from ai_runtime import app as app_module
from ai_runtime.app import create_app, to_core_investigation_callback
from contracts.v1 import IncidentBriefV1, InvestigationRequestV1
from snapshot_builder.provider import default_snapshot_provider_from_env
from storage.store import LocalFSStore, R2Store


class _StubProvider:
    def build_v1(self, req):
        raise RuntimeError("not used")

    def build_v2(self, base, ev):
        raise RuntimeError("not used")


def test_investigation_request_accepts_core_backend_fields():
    req = InvestigationRequestV1(
        incident_id="inc-42",
        investigation_id="inv-42",
        root_asset_ref="asset:srv-01",
        graph_version="agv-1",
        status="INVESTIGATING",
        window={"start": "2026-12-21T00:00:00Z", "end": "2026-12-21T01:00:00Z"},
    )
    assert req.asset_ref == "asset:srv-01"
    assert req.root_asset_ref == "asset:srv-01"


def test_callback_payload_matches_core_submit_schema():
    req = InvestigationRequestV1(
        incident_id="inc-7",
        investigation_id="inv-7",
        root_asset_ref="asset:srv-01",
        graph_version="agv-7",
    )
    brief = IncidentBriefV1(
        incident_id="inc-7",
        snapshot_id="snap-inc-7-v1",
        status="ok",
        summary="CPU spike on srv-01",
        hypotheses=[
            {
                "root_asset_ref": "asset:srv-01",
                "confidence": 0.91,
                "summary": "Saturated CPU",
                "evidence_refs": ["snapshot://snap-inc-7-v1/metrics_meso.parquet"],
            }
        ],
        checklist=["Inspect top processes"],
        citations=[{"doc_id": "rb-node-high-cpu-load", "title": "High CPU"}],
        missing_data=["asset:srv-02:traces"],
        worklog_draft="Checked CPU metrics",
        release_id="rel-v1",
    )
    cb = to_core_investigation_callback(req, brief, model="gemini-2.5-flash", wall_clock_ms=420)

    assert cb["investigation_id"] == "inv-7"
    assert cb["model"] == "gemini-2.5-flash"
    assert cb["graph_version"] == "agv-7"
    assert cb["status"] == "ok"
    assert cb["snapshot_id"] == "snap-inc-7-v1"
    assert cb["hypotheses"][0]["root_asset_ref"] == "asset:srv-01"
    assert cb["missing_data"][0] == {
        "asset_ref": "asset:srv-02",
        "signal": "traces",
        "status": "missing_data",
        "staleness_s": None,
    }
    assert cb["checklist_draft"][0] == {
        "step_id": "step-1",
        "title": "Inspect top processes",
        "runbook_ref": "rb-node-high-cpu-load",
        "risk": "LOW",
    }
    assert cb["cost"]["wall_clock_ms"] == 420
    assert cb["generated_at"].endswith("Z")
    assert "onset_at" in cb and "timeline" in cb
    assert cb["rag_abstained"] is False
    assert cb["abstain_reason"] is None
    assert cb["citations"][0]["doc_id"] == "rb-node-high-cpu-load"


def test_callback_payload_preserves_onset_timeline_and_rag_abstained():
    from contracts.v1 import AnomalyFindingV1

    req = InvestigationRequestV1(
        incident_id="inc-cb-2",
        investigation_id="inv-cb-2",
        asset_ref="asset:srv-01",
    )
    brief = IncidentBriefV1(
        incident_id="inc-cb-2",
        snapshot_id="snap-cb-2",
        status="ok",
        rag_abstained=True,
        abstain_reason="No runbook met lexical threshold",
        summary="Anomaly detected without matching runbook.",
        timeline=[
            AnomalyFindingV1(
                asset_ref="asset:srv-01",
                signal_type="metric",
                signal_name="cpu.util",
                onset_at="2026-12-20T10:01:00Z",
                score=0.85,
                causal_z=5.1,
                deviation="z=5.10",
            ),
            AnomalyFindingV1(
                asset_ref="asset:srv-01",
                signal_type="log",
                signal_name="drain:abc123",
                onset_at="2026-12-20T10:00:12Z",
                score=0.72,
                deviation="burst=5/60s",
            ),
        ],
        citations=[{"doc_id": "rb-1", "title": "CPU", "source_uri": "docs/rb-1.md", "score": 0.91}],
    )
    cb = to_core_investigation_callback(req, brief, model="gemini-2.5-flash", wall_clock_ms=100)
    assert cb["onset_at"] == "2026-12-20T10:00:12Z"
    assert len(cb["timeline"]) == 2
    assert cb["rag_abstained"] is True
    assert cb["abstain_reason"] == "No runbook met lexical threshold"
    assert cb["citations"][0]["doc_id"] == "rb-1"


def test_dispatch_token_guard_and_async_202_callback(monkeypatch):
    delivered: list[tuple[str, dict]] = []
    monkeypatch.setenv("SRE_AGENT_DISPATCH_TOKEN", "dispatch-secret")
    monkeypatch.setenv("CORE_CALLBACK_BASE_URL", "http://core-backend:8080")
    monkeypatch.setattr(app_module, "_post_callback", lambda url, payload: delivered.append((url, payload)))

    client = TestClient(create_app())

    r_unauth = client.post(
        "/v1/investigations",
        json={"incident_id": "inc-9", "investigation_id": "inv-9"},
    )
    assert r_unauth.status_code == 401

    r_bad = client.post(
        "/v1/investigations",
        headers={"Authorization": "Bearer wrong"},
        json={"incident_id": "inc-9", "investigation_id": "inv-9"},
    )
    assert r_bad.status_code == 401

    r_ok = client.post(
        "/v1/investigations",
        headers={"Authorization": "Bearer dispatch-secret"},
        json={"incident_id": "inc-9", "investigation_id": "inv-9"},
    )
    assert r_ok.status_code == 202
    assert r_ok.json() == {
        "accepted": True,
        "incident_id": "inc-9",
        "investigation_id": "inv-9",
    }
    assert len(delivered) == 1
    assert delivered[0][0] == "http://core-backend:8080/api/v1/incidents/inc-9/investigations"
    assert delivered[0][1]["investigation_id"] == "inv-9"
    assert delivered[0][1]["status"] in {"ok", "degraded", "abstain"}


def test_dispatch_token_fails_closed_unless_explicit_dev_opt_in(monkeypatch):
    monkeypatch.delenv("SRE_AGENT_DISPATCH_TOKEN", raising=False)
    monkeypatch.delenv("SRE_AGENT_ALLOW_UNAUTHENTICATED_DEV", raising=False)
    client = TestClient(create_app())

    r_closed = client.post("/v1/investigations", json={"incident_id": "inc-closed"})
    assert r_closed.status_code == 503

    monkeypatch.setenv("SRE_AGENT_ALLOW_UNAUTHENTICATED_DEV", "true")
    r_dev = client.post("/v1/investigations", json={"incident_id": "inc-dev"})
    assert r_dev.status_code == 200
    assert r_dev.json()["incident_id"] == "inc-dev"


def test_snapshot_provider_selects_r2_store_or_local_fs(monkeypatch, tmp_path):
    monkeypatch.delenv("SNAPSHOT_STORE_MODE", raising=False)
    monkeypatch.delenv("R2_ENDPOINT", raising=False)
    monkeypatch.delenv("R2_BUCKET", raising=False)
    monkeypatch.setenv("DP_DATA_ROOT", str(tmp_path))

    local_provider = default_snapshot_provider_from_env()
    assert isinstance(local_provider.builder.store, LocalFSStore)

    monkeypatch.setenv("SNAPSHOT_STORE_MODE", "r2")
    monkeypatch.setenv("R2_ENDPOINT", "http://minio:9000")
    monkeypatch.setenv("R2_BUCKET", "ar-imms-snapshots")
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "minioadmin")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "minioadmin")

    s3_provider = default_snapshot_provider_from_env()
    assert isinstance(s3_provider.builder.store, R2Store)
    assert s3_provider.builder.store.cfg.bucket == "ar-imms-snapshots"
