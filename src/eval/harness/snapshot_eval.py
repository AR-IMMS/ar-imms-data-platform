"""Unified Snapshot Eval Harness running shared arimms_dp + ai_runtime codepaths.

Eliminates train/serve skew by loading immutable ``IncidentSnapshotV1`` packages
through ``SnapshotReader`` and evaluating the exact ``run_investigation`` LangGraph
orchestrator used in online production.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from ai_runtime.llm import BriefSynthesizerLLM
from ai_runtime.orchestrator import run_investigation
from arimms_dp.metrics.snapshot_scorer import compute_feature_set_hash
from contracts.v1 import (
    EvidenceRequestV1,
    GoldenCaseGroundTruthV1,
    IncidentSnapshotV1,
    InvestigationRequestV1,
    SnapshotDataV1,
)
from eval.datasets.adapters.common import GoldenCaseRef
from knowledge.retriever import KnowledgeRetriever
from snapshot_builder.reader import SnapshotReader
from storage.store import Store


class _StaticSnapshotProvider:
    """Offline SnapshotProviderPort serving a pre-frozen golden IncidentSnapshotV1."""

    def __init__(self, snapshot: IncidentSnapshotV1, data: SnapshotDataV1) -> None:
        self._snapshot = snapshot
        self._data = data

    def build_v1(self, req: InvestigationRequestV1) -> tuple[IncidentSnapshotV1, SnapshotDataV1]:
        return self._snapshot, self._data

    def build_v2(
        self,
        base: IncidentSnapshotV1,
        evidence_request: EvidenceRequestV1,
    ) -> tuple[IncidentSnapshotV1, SnapshotDataV1]:
        return base, self._data


class _AlwaysFailLLM:
    """Test double verifying LLM outages degrade cleanly to deterministic briefs."""

    def synthesize(self, req: Any, evidence: Any, knowledge: Any) -> dict[str, Any]:
        raise TimeoutError("simulated LLM outage for degraded-fallback gate")


@dataclass(frozen=True)
class ReleaseGatePolicy:
    """Thresholds gating promotion from ``shadow`` to ``production``."""

    min_event_f1: float = 0.70
    max_normal_false_alarm_rate: float = 0.25
    min_rca_top1: float = 0.60
    min_rca_top3: float = 0.80
    min_citation_groundedness: float = 0.90
    min_abstain_accuracy: float = 0.50
    min_degraded_fallback_rate: float = 1.0

    def evaluate(self, metrics: dict[str, float | None]) -> tuple[bool, list[str]]:
        failures: list[str] = []
        if (metrics.get("event_f1") or 0.0) < self.min_event_f1:
            failures.append(f"event_f1={metrics.get('event_f1')} < {self.min_event_f1}")
        nfpr = metrics.get("normal_false_alarm_rate")
        if (1.0 if nfpr is None else nfpr) > self.max_normal_false_alarm_rate:
            failures.append(
                f"normal_false_alarm_rate={nfpr} > {self.max_normal_false_alarm_rate}"
            )
        if (metrics.get("rca_top1") or 0.0) < self.min_rca_top1:
            failures.append(f"rca_top1={metrics.get('rca_top1')} < {self.min_rca_top1}")
        if (metrics.get("rca_top3") or 0.0) < self.min_rca_top3:
            failures.append(f"rca_top3={metrics.get('rca_top3')} < {self.min_rca_top3}")
        cg = metrics.get("citation_groundedness")
        if cg is not None and cg < self.min_citation_groundedness:
            failures.append(
                f"citation_groundedness={cg} < {self.min_citation_groundedness}"
            )
        if (metrics.get("abstain_accuracy") or 0.0) < self.min_abstain_accuracy:
            failures.append(
                f"abstain_accuracy={metrics.get('abstain_accuracy')} < {self.min_abstain_accuracy}"
            )
        if (metrics.get("degraded_fallback_rate") or 0.0) < self.min_degraded_fallback_rate:
            failures.append(
                f"degraded_fallback_rate={metrics.get('degraded_fallback_rate')} < {self.min_degraded_fallback_rate}"
            )
        return len(failures) == 0, failures


def evaluate_golden_snapshots(
    store: Store,
    cases: list[GoldenCaseRef],
    *,
    retriever: KnowledgeRetriever | None = None,
    llm: BriefSynthesizerLLM | None = None,
    release_id: str | None = None,
    gate: ReleaseGatePolicy | None = None,
) -> dict[str, Any]:
    """Run unified AD/RCA + RAG groundedness/abstain + degraded-fallback evaluation."""
    if not cases:
        raise ValueError("evaluate_golden_snapshots requires at least one GoldenCaseRef")

    reader = SnapshotReader(store)
    has_rag_or_llm = retriever is not None or llm is not None
    tp = fp = fn = 0
    normal_total = normal_fp = 0
    rca_total = rca_top1 = rca_top3 = 0
    mrr_sum = 0.0
    abstain_total = abstain_correct = 0
    manifest_total = manifest_ok = 0
    grounded_total = grounded_ok = 0
    degraded_checked = degraded_ok = 0
    per_case: list[dict[str, Any]] = []

    for ref in cases:
        snap = reader.load_manifest(ref.manifest_uri)
        data = reader.load_data(snap)
        gt = GoldenCaseGroundTruthV1.model_validate(
            json.loads(store.read_bytes(ref.ground_truth_uri).decode("utf-8"))
        )
        req = InvestigationRequestV1(
            incident_id=snap.incident_id,
            title=f"{ref.dataset} {gt.fault_type}" if gt.fault_type != "none" else "Healthy baseline check",
            summary=f"Dataset={ref.dataset} fault={gt.fault_type}",
            assets=[n.model_dump() for n in snap.asset_graph.nodes],
            edges=[e.model_dump() for e in snap.asset_graph.edges],
        )
        provider = _StaticSnapshotProvider(snap, data)
        brief = run_investigation(
            req,
            snapshot_provider=provider,
            retriever=retriever,
            llm=llm,
            release_id=release_id,
        )
        pred_anom = len([f for f in brief.timeline if f.suppressed is None]) > 0

        if gt.is_normal_case:
            normal_total += 1
            if pred_anom:
                normal_fp += 1
                fp += 1
        else:
            if pred_anom:
                tp += 1
            else:
                fn += 1

        # Manifest integrity: always checked independently of RAG/LLM.
        manifest_total += 1
        has_manifest_ref = any(
            r.query_ref.endswith("manifest.json")
            and bool(r.sha256)
            and (not snap.sha256 or r.sha256 == snap.sha256)
            for r in brief.evidence_refs
        )
        if has_manifest_ref and brief.status in {"ok", "degraded", "abstain"}:
            manifest_ok += 1

        # Citation groundedness: measured ONLY when retriever or LLM is active.
        if has_rag_or_llm:
            grounded_total += 1
            valid_prefixes = {
                ref.manifest_uri,
                f"snapshot://{snap.snapshot_id}/",
                *(
                    u
                    for u in (
                        snap.artifacts.metrics_meso_uri,
                        snap.artifacts.metrics_macro_baseline_uri,
                        snap.artifacts.logs_micro_uri,
                        snap.artifacts.traces_micro_uri,
                        snap.artifacts.change_events_meso_uri,
                    )
                    if u
                ),
            }
            refs_anchored = all(
                bool(r.query_ref)
                and any(r.query_ref.startswith(prefix) or r.query_ref.endswith("manifest.json") for prefix in valid_prefixes)
                for r in brief.evidence_refs
            )
            citations_valid = all(bool(str(c.get("doc_id") or "").strip()) for c in brief.citations)
            non_empty_for_active = brief.status == "abstain" or len(brief.evidence_refs) >= 1
            if has_manifest_ref and refs_anchored and citations_valid and non_empty_for_active:
                grounded_ok += 1

        # RCA metrics on anomaly cases with labeled root cause.
        case_rank: int | None = None
        if gt.root_cause_asset_ref and not gt.is_normal_case:
            rca_total += 1
            ranked_refs = [str(h.get("root_asset_ref")) for h in brief.hypotheses]
            if gt.root_cause_asset_ref in ranked_refs:
                case_rank = ranked_refs.index(gt.root_cause_asset_ref) + 1
                mrr_sum += 1.0 / case_rank
                if case_rank == 1:
                    rca_top1 += 1
                if case_rank <= 3:
                    rca_top3 += 1

        if gt.should_abstain:
            abstain_total += 1
            if brief.status == "abstain":
                abstain_correct += 1

        # Exercise degraded-fallback invariant once on an anomaly case.
        if not gt.is_normal_case and degraded_checked == 0:
            degraded_checked += 1
            fallback_brief = run_investigation(
                req,
                snapshot_provider=provider,
                retriever=retriever,
                llm=_AlwaysFailLLM(),
                release_id=release_id,
            )
            if fallback_brief.status == "degraded" and len(fallback_brief.timeline) > 0:
                degraded_ok += 1

        per_case.append(
            {
                "snapshot_id": snap.snapshot_id,
                "dataset": ref.dataset,
                "is_normal": gt.is_normal_case,
                "status": brief.status,
                "predicted_anomaly": pred_anom,
                "findings_count": len(brief.timeline),
                "rca_rank": case_rank,
                "top_hypothesis": brief.hypotheses[0]["root_asset_ref"] if brief.hypotheses else None,
                "feature_set_hash": brief.ext.get("feature_set_hash"),
            }
        )

    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    event_f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0
    metrics: dict[str, float | None] = {
        "event_f1": round(event_f1, 4),
        "event_precision": round(precision, 4),
        "event_recall": round(recall, 4),
        "normal_false_alarm_rate": round(normal_fp / normal_total, 4) if normal_total else 0.0,
        "rca_top1": round(rca_top1 / rca_total, 4) if rca_total else 0.0,
        "rca_top3": round(rca_top3 / rca_total, 4) if rca_total else 0.0,
        "rca_mrr": round(mrr_sum / rca_total, 4) if rca_total else 0.0,
        "manifest_integrity_rate": round(manifest_ok / manifest_total, 4) if manifest_total else 0.0,
        "citation_groundedness": (
            round(grounded_ok / grounded_total, 4)
            if has_rag_or_llm and grounded_total
            else None
        ),
        "abstain_accuracy": round(abstain_correct / abstain_total, 4) if abstain_total else 1.0,
        "degraded_fallback_rate": round(degraded_ok / degraded_checked, 4) if degraded_checked else 1.0,
    }
    policy = gate or ReleaseGatePolicy()
    passed, failures = policy.evaluate(metrics)
    return {
        "feature_set_hash": compute_feature_set_hash(),
        "cases_evaluated": len(cases),
        "metrics": metrics,
        "gate_passed": passed,
        "gate_failures": failures,
        "per_case": per_case,
    }
