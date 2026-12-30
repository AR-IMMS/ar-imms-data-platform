"""Offline contract, synthesizer fallback warning, and FastAPI router tests."""

from __future__ import annotations

import json
from typing import Any

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from ai_runtime.scheduling import agent as agent_module
from ai_runtime.scheduling.agent import run_proactive_scan, run_proposal_request
from ai_runtime.scheduling.router import create_scheduling_app
from contracts.v1.scheduling import (
    AlertSeverity,
    CandidateSlotV1,
    FallbackReasonCode,
    GraphEdgeKind,
    GuardrailFindingCode,
    GuardrailFindingV1,
    GuardrailSeverity,
    ProposalCallbackMode,
    ProposalCallbackStatus,
    ProposalTriggerSource,
    ProposalUrgency,
    SchedulingDispatchGraphEdgeV1,
    SchedulingDispatchGraphNodeV1,
    SchedulingDispatchGraphSnapshotV1,
    SchedulingDispatchPolicyV1,
    SchedulingProposalCallbackV1,
    SchedulingProposalRequestV1,
    SchedulingScanRecurringAlertV1,
    SchedulingScanRequestV1,
    SynthesisMode,
)


def _sample_request_dict(**overrides: Any) -> dict[str, Any]:
    base = {
        "schema_version": "1.0",
        "event_time_utc": "2026-12-27T10:00:00Z",
        "request_id": "req-1",
        "trace_id": None,
        "callback_url": None,
        "dc_timezone": "Asia/Ho_Chi_Minh",
        "proposal_id": "prp-demo-1",
        "trigger_source": "ON_DEMAND",
        "urgency": "URGENT",
        "target_asset_refs": ["asset:node-01"],
        "duration_minutes": 30,
        "search_from_utc": "2026-12-27T10:00:00Z",
        "search_to_utc": "2026-12-27T14:00:00Z",
        "policy": {"preferred_hours": [], "max_concurrent_windows_per_rack": 2},
        "graph_snapshot": {
            "graph_version": "agv-1",
            "nodes": [
                {
                    "ref": "asset:node-01",
                    "kind": "asset",
                    "name": "Node 01",
                    "status": "ACTIVE",
                    "asset_type": "NODE",
                }
            ],
            "edges": [],
        },
        "active_change_freezes": [],
        "existing_windows": [],
        "incident_id": "inc-1",
        "ticket_id": None,
        "pm_occurrence_id": None,
    }
    base.update(overrides)
    return base


def test_inbound_tolerant_and_outbound_strict_golden_rules():
    # Tolerant consumer ignores unknown future additive field and missing/null node.status
    req = SchedulingProposalRequestV1(
        **_sample_request_dict(
            future_additive_field="safe-to-ignore",
            graph_snapshot={
                "graph_version": "agv-1",
                "nodes": [
                    {
                        "ref": "asset:node-01",
                        "kind": "asset",
                        "name": "Node 01",
                        "asset_type": None,
                    }
                ],
                "edges": [],
            },
        )
    )
    assert req.proposal_id == "prp-demo-1"
    assert req.graph_snapshot.nodes[0].status == "ACTIVE"

    # Strict producer forbids HARD_BLOCK inside CandidateSlotV1.soft_warnings
    with pytest.raises(ValidationError):
        CandidateSlotV1(
            slot_index=0,
            starts_at_utc="2026-12-27T10:00:00Z",
            ends_at_utc="2026-12-27T10:30:00Z",
            score=100.0,
            blast_radius_count=0,
            soft_warnings=[
                GuardrailFindingV1(
                    code=GuardrailFindingCode.CHANGE_FREEZE_OVERLAP,
                    severity=GuardrailSeverity.HARD_BLOCK,
                    message="illegal",
                )
            ],
        )

    # Strict producer forbids unknown extra fields / generic ext blob
    with pytest.raises(ValidationError):
        SchedulingProposalCallbackV1(
            proposal_id="prp-1",
            event_time_utc="2026-12-27T10:00:00Z",
            ingested_time_utc="2026-12-27T10:00:01Z",
            status=ProposalCallbackStatus.ABSTAINED,
            synthesis_mode=SynthesisMode.ABSTAINED,
            ext={"unexpected": True},  # type: ignore[call-arg]
        )


def test_explicit_llm_fallback_warnings_and_grounded_llm_mode():
    req = SchedulingProposalRequestV1(**_sample_request_dict())

    # 1. llm=None -> LLM_NOT_CONFIGURED with unmistakable engineer warning
    cb_none = run_proposal_request(req, llm=None)
    assert cb_none.synthesis_mode == SynthesisMode.DETERMINISTIC_FALLBACK
    assert cb_none.fallback_reason_code == FallbackReasonCode.LLM_NOT_CONFIGURED
    assert cb_none.rationale is not None
    assert "GEMINI_API_KEY" in cb_none.rationale
    assert "KHÔNG phải phân tích" in cb_none.rationale

    # 2. llm raises RuntimeError -> LLM_UNAVAILABLE
    class _BrokenLLM:
        def synthesize_scheduling(self, prompt_payload: dict[str, Any]) -> dict[str, Any]:
            raise RuntimeError("Gemini API HTTP 503")

    cb_err = run_proposal_request(req, llm=_BrokenLLM())
    assert cb_err.synthesis_mode == SynthesisMode.DETERMINISTIC_FALLBACK
    assert cb_err.fallback_reason_code == FallbackReasonCode.LLM_UNAVAILABLE
    assert cb_err.rationale and "LLM tạm thời không khả dụng" in cb_err.rationale

    # 3. llm returns invalid output -> LLM_INVALID_OUTPUT
    class _BadJsonLLM:
        def synthesize_scheduling(self, prompt_payload: dict[str, Any]) -> dict[str, Any]:
            return {"rationale": ""}

    cb_bad = run_proposal_request(req, llm=_BadJsonLLM())
    assert cb_bad.synthesis_mode == SynthesisMode.DETERMINISTIC_FALLBACK
    assert cb_bad.fallback_reason_code == FallbackReasonCode.LLM_INVALID_OUTPUT

    # 4. Working LLM + RAG retriever -> LLM_RAG, fallback_reason_code is None
    class _StubAnswer:
        abstained = False
        citations = [{"doc_id": "rb-node-01", "title": "Node Maintenance", "section": "Steps"}]
        action_checklist = ["Drain node traffic cleanly"]

    class _StubRetriever:
        def answer(self, query: str, **kwargs: Any) -> Any:
            return _StubAnswer()

    class _GoodLLM:
        def synthesize_scheduling(self, prompt_payload: dict[str, Any]) -> dict[str, Any]:
            return {
                "rationale": "Selected earliest safe URGENT slot with zero N+1 impact.",
                "checklist_draft": [{"title": "Drain traffic", "runbook_ref": "rb-node-01"}],
            }

    cb_ok = run_proposal_request(req, retriever=_StubRetriever(), llm=_GoodLLM())
    assert cb_ok.synthesis_mode == SynthesisMode.LLM_RAG
    assert cb_ok.fallback_reason_code is None
    assert cb_ok.citations[0].source_id == "rb-node-01"
    assert cb_ok.checklist_draft[0].title == "Drain traffic"


def test_router_auth_and_async_202_callbacks(monkeypatch):
    delivered: list[tuple[str, str, dict[str, Any]]] = []

    def _fake_post(url: str, payload: SchedulingProposalCallbackV1, *, idempotency_key: str, timeout_s: float = 15.0):
        delivered.append((url, idempotency_key, json.loads(payload.model_dump_json())))

    monkeypatch.setattr(agent_module, "post_scheduling_callback", _fake_post)
    monkeypatch.setattr("ai_runtime.scheduling.router.post_scheduling_callback", _fake_post)
    monkeypatch.delenv("SCHEDULING_AGENT_DISPATCH_TOKEN", raising=False)
    monkeypatch.delenv("SCHEDULING_AGENT_TOKEN", raising=False)
    monkeypatch.delenv("SRE_AGENT_DISPATCH_TOKEN", raising=False)
    monkeypatch.delenv("SRE_AGENT_ALLOW_UNAUTHENTICATED_DEV", raising=False)
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)

    client = TestClient(create_scheduling_app())

    # Fail-closed 503 when no token configured
    r_503 = client.post("/v1/scheduling/propose", json=_sample_request_dict())
    assert r_503.status_code == 503

    monkeypatch.setenv("SCHEDULING_AGENT_TOKEN", "sched-secret")
    monkeypatch.delenv("CORE_CALLBACK_BASE_URL", raising=False)
    r_401 = client.post(
        "/v1/scheduling/propose",
        headers={"Authorization": "Bearer wrong"},
        json=_sample_request_dict(),
    )
    assert r_401.status_code == 401

    # Fail-closed 400 when callback_url is provided without CORE_CALLBACK_BASE_URL
    r_cb_unset = client.post(
        "/v1/scheduling/propose",
        headers={"Authorization": "Bearer sched-secret"},
        json=_sample_request_dict(callback_url="http://core:3000/api/v1/scheduling/proposals/callback"),
    )
    assert r_cb_unset.status_code == 400

    # Fail-closed 400 when callback_url origin mismatches CORE_CALLBACK_BASE_URL
    monkeypatch.setenv("CORE_CALLBACK_BASE_URL", "http://core:3000")
    r_cb_evil = client.post(
        "/v1/scheduling/propose",
        headers={"Authorization": "Bearer sched-secret"},
        json=_sample_request_dict(callback_url="http://evil.example/cb"),
    )
    assert r_cb_evil.status_code == 400

    # Async 202 for /propose with allowed callback origin
    r_propose = client.post(
        "/v1/scheduling/propose",
        headers={"Authorization": "Bearer sched-secret"},
        json=_sample_request_dict(callback_url="http://core:3000/api/v1/scheduling/proposals/callback"),
    )
    assert r_propose.status_code == 202
    assert r_propose.json() == {
        "schema_version": "1.0",
        "accepted": True,
        "proposal_id": "prp-demo-1",
        "scan_id": None,
    }
    assert len(delivered) == 1
    assert delivered[0][1] == "prp-cb:prp-demo-1"
    assert delivered[0][2]["callback_mode"] == "UPDATE_EXISTING"
    assert delivered[0][2]["fallback_reason_code"] == "LLM_NOT_CONFIGURED"

    # Sync 200 for /scan with CREATE_FROM_SCAN payload
    scan_payload = {
        "schema_version": "1.0",
        "event_time_utc": "2026-12-27T10:00:00Z",
        "request_id": "req-scan",
        "callback_url": None,
        "dc_timezone": "Asia/Ho_Chi_Minh",
        "scan_id": "scan-99",
        "lookback_days": 14,
        "horizon_days": 7,
        "search_from_utc": "2026-12-27T10:00:00Z",
        "search_to_utc": "2026-12-28T10:00:00Z",
        "policy": {"preferred_hours": [], "max_concurrent_windows_per_rack": 2},
        "graph_snapshot": {
            "graph_version": "agv-1",
            "nodes": [
                {"ref": "rack:rack-01", "kind": "rack", "name": "Rack 01", "status": "ACTIVE", "asset_type": None},
                {"ref": "asset:node-01", "kind": "asset", "name": "Node 01", "status": "ACTIVE", "asset_type": "NODE"},
            ],
            "edges": [{"src_ref": "rack:rack-01", "dst_ref": "asset:node-01", "kind": "contains"}],
        },
        "active_change_freezes": [],
        "existing_windows": [],
        "recurring_alerts": [
            {
                "alert_id": "alt-crit",
                "asset_ref": "asset:node-01",
                "rack_id": "rack-01",
                "room_id": None,
                "rule_uid": "thermal_high",
                "severity": "CRITICAL",
                "occurrence_count": 3,
                "last_seen_at_utc": "2026-12-27T09:50:00Z",
            }
        ],
        "upcoming_occurrences": [],
    }
    r_scan = client.post(
        "/v1/scheduling/scan?sync=true",
        headers={"Authorization": "Bearer sched-secret"},
        json=scan_payload,
    )
    assert r_scan.status_code == 200
    body = r_scan.json()
    assert body["scan_id"] == "scan-99"
    assert len(body["proposals"]) == 1
    p = body["proposals"][0]
    assert p["callback_mode"] == "CREATE_FROM_SCAN"
    assert p["scan_id"] == "scan-99"
    assert p["trigger_source"] == "PROACTIVE_SCAN"
    assert p["urgency"] == "URGENT"
    assert p["target_asset_refs"] == ["asset:node-01"]
    assert p["fallback_reason_code"] == "LLM_NOT_CONFIGURED"

    # Fail-closed 400 on /scan when callback_url origin mismatches
    r_scan_evil = client.post(
        "/v1/scheduling/scan",
        headers={"Authorization": "Bearer sched-secret"},
        json={**scan_payload, "callback_url": "http://evil.example/scan-cb"},
    )
    assert r_scan_evil.status_code == 400


def test_post_scheduling_callback_blocks_redirects() -> None:
    from urllib.request import Request

    from ai_runtime.http_security import NoRedirectHandler

    handler = NoRedirectHandler()
    req = Request("http://core:3000/cb", method="POST")
    with pytest.raises(Exception, match="Redirect blocked"):
        handler.redirect_request(req, None, 302, "Found", {}, "http://evil.example/steal")


def test_resolve_default_llm_supports_flexible_providers(monkeypatch: pytest.MonkeyPatch) -> None:
    from ai_runtime.llm import GeminiLLMProvider, OpenAICompatibleLLMProvider
    from ai_runtime.scheduling.router import _resolve_default_llm
    from ai_runtime.scheduling.synthesizer import LLMClientSchedulingAdapter

    for key in ("LLM_PROVIDER", "LLM_MODEL", "LLM_BASE_URL", "LLM_API_KEY", "GEMINI_API_KEY", "GEMINI_MODEL"):
        monkeypatch.delenv(key, raising=False)

    assert _resolve_default_llm(None) is None

    monkeypatch.setenv("LLM_PROVIDER", "openai_compatible")
    monkeypatch.setenv("LLM_BASE_URL", "http://local-llm:8000/v1")
    monkeypatch.setenv("LLM_MODEL", "qwen2.5-7b")
    monkeypatch.setenv("LLM_API_KEY", "sk-local")
    oai = _resolve_default_llm(None)
    assert isinstance(oai, LLMClientSchedulingAdapter)
    assert isinstance(oai._llm, OpenAICompatibleLLMProvider)
    assert oai._llm.model_name == "qwen2.5-7b"
    assert oai._llm.base_url == "http://local-llm:8000/v1"

    monkeypatch.setenv("LLM_PROVIDER", "gemini")
    monkeypatch.setenv("LLM_MODEL", "gemini-2.5-flash")
    monkeypatch.setenv("GEMINI_API_KEY", "gem-secret")
    monkeypatch.delenv("LLM_API_KEY", raising=False)
    monkeypatch.delenv("LLM_BASE_URL", raising=False)
    gem = _resolve_default_llm(None)
    assert isinstance(gem, LLMClientSchedulingAdapter)
    assert isinstance(gem._llm, GeminiLLMProvider)
    assert gem._llm.model_name == "gemini-2.5-flash"


def test_resolve_default_retriever_passes_configured_embedder(monkeypatch: pytest.MonkeyPatch) -> None:
    from ai_runtime.scheduling.router import _resolve_default_retriever

    captured: dict[str, Any] = {}
    sentinel_embedder = object()

    class _FakeRetriever:
        def __init__(self, *, qdrant_url: str, embedder: Any = None) -> None:
            captured["qdrant_url"] = qdrant_url
            captured["embedder"] = embedder

    monkeypatch.setenv("QDRANT_URL", "http://qdrant:6333")
    monkeypatch.setattr("knowledge.embedder.create_embedder_from_env", lambda: sentinel_embedder)
    monkeypatch.setattr("knowledge.retriever.KnowledgeRetriever", _FakeRetriever)

    result = _resolve_default_retriever(None)
    assert isinstance(result, _FakeRetriever)
    assert captured == {"qdrant_url": "http://qdrant:6333", "embedder": sentinel_embedder}
