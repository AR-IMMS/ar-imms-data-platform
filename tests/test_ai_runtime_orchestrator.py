"""Offline tests for the LangGraph <= 2-round ai-runtime orchestrator and guardrails."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from qdrant_client import QdrantClient

from ai_runtime.llm import NoopLLMProvider
from ai_runtime.orchestrator import MAX_ROUNDS, run_investigation
from contracts.common import EvidenceRef
from contracts.v1 import (
    AssetGraphNodeV1,
    EvidenceBundleV1,
    HorizonWindowV1,
    InvestigationRequestV1,
    KnowledgeAnswerV1,
    LLMMessage,
    LLMResponse,
    LLMToolSpec,
    LLMUsage,
)
from knowledge.indexer import KnowledgeIndexer
from knowledge.retriever import KnowledgeRetriever
from snapshot_builder.builder import SnapshotBuilder
from snapshot_builder.clients import LogEntryRow, MetricPointRow
from snapshot_builder.provider import StoreBackedSnapshotProvider
from storage.store import LocalFSStore

REPO_ROOT = Path(__file__).resolve().parents[1]
_T0_MS = int(datetime(2026, 12, 20, 10, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)


class _StubLLM:
    provider_name = "stub"
    model_name = "stub-1"

    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.calls = 0

    def generate_structured(
        self,
        messages: list[LLMMessage],
        *,
        json_schema: dict[str, Any],
        schema_name: str,
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> LLMResponse:
        _ = (json_schema, schema_name, temperature, max_tokens)
        self.calls += 1
        if self.fail:
            raise TimeoutError("simulated LLM timeout")
        import json as _json

        user_msg = next((m.content for m in messages if m.role == "user"), "")
        raw_json = user_msg.split("VERIFIED_EVIDENCE:\n", 1)[-1]
        payload = _json.loads(raw_json)
        top = (
            payload["rca_hypotheses"][0]["root_asset_ref"]
            if payload.get("rca_hypotheses")
            else "unknown"
        )
        findings = payload.get("findings") or []
        first_ref = (findings[0].get("evidence") or {}).get("query_ref") if findings else None
        refs = [r for r in [first_ref, "http://hallucinated.example/fake"] if r]
        return LLMResponse(
            parsed_json={
                "summary": f"Synthesized root cause {top} for {payload['incident_id']}.",
                "checklist": (payload.get("rag_checklist") or [])[:2],
                "worklog_draft": f"Investigated {top}.",
                "evidence_query_refs": refs,
            },
            provider=self.provider_name,
            model=self.model_name,
            usage=LLMUsage(prompt_tokens=100, completion_tokens=40, total_tokens=140),
        )

    def generate_with_tools(
        self,
        messages: list[LLMMessage],
        *,
        tools: list[LLMToolSpec],
        temperature: float | None = None,
        max_tokens: int | None = None,
    ) -> LLMResponse:
        _ = (messages, tools, temperature, max_tokens)
        return LLMResponse(content="", provider=self.provider_name, model=self.model_name)


def _in_memory_retriever() -> KnowledgeRetriever:
    client = QdrantClient(":memory:")
    indexer = KnowledgeIndexer(client=client)
    indexer.index_runbooks_dir(REPO_ROOT / "definitions" / "runbooks", collection="runbooks")
    return KnowledgeRetriever(client=client)


def _cooling_provider(tmp_path: Path) -> StoreBackedSnapshotProvider:
    class _Metrics:
        def fetch_metrics(
            self, nodes: list[AssetGraphNodeV1], window: HorizonWindowV1
        ) -> tuple[list[MetricPointRow], list[EvidenceRef]]:
            is_macro = window.end_ms < _T0_MS - 3600_000
            rows = [
                MetricPointRow(
                    ts_ms=window.start_ms + i * 15_000,
                    asset_ref="asset:srv-01",
                    node_id="node-01",
                    metric_name="host.thermal.max_temp_c",
                    value=52.0 + (i % 2) * 0.4 if is_macro else 90.0,
                )
                for i in range(10)
            ]
            return rows, [EvidenceRef(source="prometheus", query_ref="thermal_q")]

    class _Logs:
        def fetch_logs(
            self, nodes: list[AssetGraphNodeV1], window: HorizonWindowV1
        ) -> tuple[list[LogEntryRow], list[EvidenceRef]]:
            _ = nodes
            return (
                [
                    LogEntryRow(
                        ts_ms=window.start_ms + i * 4000,
                        asset_ref="asset:srv-01",
                        node_id="node-01",
                        service="kernel",
                        severity="ERROR",
                        body=f"thermal rack crac overheating fan rpm spike {i}",
                    )
                    for i in range(4)
                ],
                [EvidenceRef(source="loki", query_ref='{severity="error"}')],
            )

    builder = SnapshotBuilder(
        LocalFSStore(tmp_path),
        metrics_client=_Metrics(),
        logs_client=_Logs(),
    )
    return StoreBackedSnapshotProvider(LocalFSStore(tmp_path), builder=builder)


def _cooling_request() -> InvestigationRequestV1:
    return InvestigationRequestV1(
        incident_id="inc-orch-cool",
        title="Rack overheating thermal fan rpm CRAC degradation",
        alerts=[{"starts_at": "2026-12-20T10:02:00Z"}],
        assets=[
            {"asset_ref": "asset:srv-01", "type_code": "SERVER", "name": "Srv1", "telemetry": {"node_id": "node-01"}},
            {"asset_ref": "rack:r1", "kind": "rack", "name": "Rack R1"},
            {"asset_ref": "asset:crac-01", "type_code": "COOLING", "name": "CRAC 01"},
        ],
        edges=[
            {"edge_id": "e1", "src_asset_ref": "rack:r1", "dst_asset_ref": "asset:srv-01", "kind": "contains"},
            {"edge_id": "e2", "src_asset_ref": "rack:r1", "dst_asset_ref": "asset:crac-01", "kind": "cooled_by"},
        ],
    )


def test_orchestrator_happy_path_strips_hallucinated_refs(tmp_path: Path) -> None:
    brief = run_investigation(
        _cooling_request(),
        snapshot_provider=_cooling_provider(tmp_path),
        retriever=_in_memory_retriever(),
        llm=_StubLLM(),
        release_id="rel-test-1",
    )
    assert brief.status == "ok"
    assert brief.release_id == "rel-test-1"
    assert brief.snapshot_id == "snap-inc-orch-cool-v1"
    assert len(brief.hypotheses) >= 1
    assert len(brief.checklist) >= 1
    # Hallucinated URL from LLM must never pass guardrail validation.
    assert all("hallucinated.example" not in r.query_ref for r in brief.evidence_refs)
    assert any("manifest.json" in r.query_ref for r in brief.evidence_refs)


def test_orchestrator_degrades_cleanly_on_llm_timeout(tmp_path: Path) -> None:
    brief = run_investigation(
        _cooling_request(),
        snapshot_provider=_cooling_provider(tmp_path),
        retriever=_in_memory_retriever(),
        llm=_StubLLM(fail=True),
    )
    assert brief.status == "degraded"
    assert "Deterministic analysis" in brief.summary
    assert len(brief.hypotheses) >= 1
    assert len(brief.timeline) >= 1
    assert len(brief.evidence_refs) >= 1


def test_orchestrator_round2_expansion_is_hard_capped_at_two(tmp_path: Path) -> None:
    class _CountingProvider:
        def __init__(self) -> None:
            self.v1_calls = 0
            self.v2_calls = 0
            self._inner = StoreBackedSnapshotProvider(LocalFSStore(tmp_path))

        def build_v1(self, req: InvestigationRequestV1):
            self.v1_calls += 1
            return self._inner.build_v1(req)

        def build_v2(self, base, ev_req):
            assert ev_req.round == MAX_ROUNDS
            assert ev_req.requested_horizon == "6h"
            self.v2_calls += 1
            return self._inner.build_v2(base, ev_req)

    counter = _CountingProvider()
    req = InvestigationRequestV1(
        incident_id="inc-orch-empty",
        title="quantum flux capacitor hyperspace drift",
        alerts=[{"starts_at": "2026-12-20T10:02:00Z"}],
        assets=[{"asset_ref": "workload:mystery", "kind": "workload", "name": "mystery"}],
    )
    brief = run_investigation(
        req,
        snapshot_provider=counter,
        retriever=_in_memory_retriever(),
        llm=NoopLLMProvider(),
    )
    assert counter.v1_calls == 1
    assert counter.v2_calls == 1
    assert brief.snapshot_id == "snap-inc-orch-empty-v2"
    assert brief.status == "abstain"
    assert brief.rag_abstained is True
    assert brief.abstain_reason


def test_brief_marks_rag_abstained_when_findings_exist_without_runbook() -> None:
    from ai_runtime.brief_builder import build_incident_brief
    from contracts.v1 import AnomalyFindingV1, EvidenceBundleV1, KnowledgeAnswerV1

    req = InvestigationRequestV1(incident_id="inc-rag-miss", title="Unknown sensor drift")
    ev = EvidenceBundleV1(
        incident_id="inc-rag-miss",
        snapshot_id="snap-rag-miss",
        findings=[
            AnomalyFindingV1(
                asset_ref="asset:srv-01",
                signal_type="metric",
                signal_name="custom.flux",
                onset_at="2026-12-20T10:00:05Z",
                score=0.9,
                causal_z=6.2,
                deviation="z=6.20",
            )
        ],
    )
    know = KnowledgeAnswerV1(abstained=True, abstain_reason="No matching runbook found")
    brief = build_incident_brief(req, ev, know, llm=_StubLLM())
    assert brief.rag_abstained is True
    assert brief.abstain_reason == "No matching runbook found"
    assert brief.checklist == []
    assert len(brief.timeline) == 1


def test_adaptive_stop_policy_early_stop_and_budget_limits() -> None:
    import time as _time
    from ai_runtime.orchestrator import evaluate_stop_condition
    from contracts.v1 import AnomalyFindingV1, IncidentSnapshotV1, InvestigationBudgetV1, SnapshotArtifactURIsV1, SnapshotHorizonsV1, HorizonWindowV1, AssetGraphSnapshotV1

    def _snap(missing: list[str] | None = None) -> IncidentSnapshotV1:
        w = HorizonWindowV1(start_ms=0, end_ms=60_000, step_s=15)
        return IncidentSnapshotV1(
            snapshot_id="snap-test",
            incident_id="inc-test",
            triggered_at="2026-12-20T10:00:00Z",
            t_true_start_ms=0,
            horizons=SnapshotHorizonsV1(micro=w, meso=w, macro=w),
            asset_graph=AssetGraphSnapshotV1(graph_version="v1", generated_at="2026-12-20T10:00:00Z"),
            artifacts=SnapshotArtifactURIsV1(),
            missing_sources=missing or [],
            sha256="abc",
        )

    now = _time.monotonic()
    budget = InvestigationBudgetV1(
        max_rounds=4,
        max_tool_calls=10,
        max_total_tokens=1000,
        min_confidence_to_stop=0.75,
        min_corroborated_signals=2,
    )
    ev = EvidenceBundleV1(
        incident_id="inc-test",
        findings=[
            AnomalyFindingV1(asset_ref="asset:a", signal_type="metric", signal_name="cpu", onset_at="2026-12-20T10:00:00Z", score=0.9, deviation="z=5"),
            AnomalyFindingV1(asset_ref="asset:a", signal_type="log", signal_name="oom", onset_at="2026-12-20T10:00:05Z", score=0.8, deviation="err"),
        ],
        rca_hypotheses=[{"root_asset_ref": "asset:a", "confidence": 0.85}],
    )
    know = KnowledgeAnswerV1(abstained=True)

    # Sufficient multi-signal evidence -> stops early in round 1.
    d1 = evaluate_stop_condition(
        {"round": 1, "start_ts": now, "deadline_ts": now + 60, "snapshot": _snap(), "evidence": ev, "knowledge": know, "tool_calls_used": 3, "tokens_used": 100},
        budget,
        now_ts=now,
    )
    assert d1.should_stop is True
    assert d1.reason == "SUFFICIENT_EVIDENCE"

    # Missing baseline -> does NOT stop early in round 1.
    d2 = evaluate_stop_condition(
        {"round": 1, "start_ts": now, "deadline_ts": now + 60, "snapshot": _snap(), "evidence": ev.model_copy(update={"missing_data": ["macro_baseline_fallback"]}), "knowledge": know, "tool_calls_used": 3, "tokens_used": 100},
        budget,
        now_ts=now,
    )
    assert d2.should_stop is False

    # Round 2 with no new findings/citations -> stops with NO_NEW_INFORMATION.
    d3 = evaluate_stop_condition(
        {"round": 2, "start_ts": now, "deadline_ts": now + 60, "snapshot": _snap(), "evidence": ev.model_copy(update={"rca_hypotheses": [{"root_asset_ref": "asset:a", "confidence": 0.4}]}), "knowledge": know, "tool_calls_used": 5, "tokens_used": 100, "prev_findings_count": 2, "prev_citations_count": 0},
        budget,
        now_ts=now,
    )
    assert d3.should_stop is True
    assert d3.reason == "NO_NEW_INFORMATION"

    # Budget token cap hit.
    d4 = evaluate_stop_condition(
        {"round": 1, "start_ts": now, "deadline_ts": now + 60, "snapshot": _snap(), "evidence": ev, "knowledge": know, "tool_calls_used": 3, "tokens_used": 1200},
        budget,
        now_ts=now,
    )
    assert d4.should_stop is True
    assert d4.reason == "BUDGET_MAX_TOKENS"

