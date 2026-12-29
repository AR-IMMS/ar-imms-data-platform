"""Block 4: Guardrail, strict evidence_refs validation, and deterministic degraded fallback."""

from __future__ import annotations

import math
from typing import Any

from ai_runtime.llm import BRIEF_RESPONSE_JSON_SCHEMA, build_brief_messages
from contracts.common import EvidenceRef
from contracts.v1 import (
    EvidenceBundleV1,
    IncidentBriefV1,
    IncidentSnapshotV1,
    InvestigationRequestV1,
    KnowledgeAnswerV1,
    LLMClientPort,
)


def _safe_nonneg_int(value: Any) -> int:
    if value is None or isinstance(value, bool):
        return 0
    try:
        num = float(value)
    except (TypeError, ValueError, OverflowError):
        return 0
    if not math.isfinite(num):
        return 0
    return max(0, int(num))


def _collect_verified_refs(
    snapshot: IncidentSnapshotV1 | None,
    evidence: EvidenceBundleV1,
    knowledge: KnowledgeAnswerV1,
) -> list[EvidenceRef]:
    refs: list[EvidenceRef] = []
    seen: set[str] = set()

    def _add(ref: EvidenceRef) -> None:
        if ref.query_ref not in seen:
            seen.add(ref.query_ref)
            refs.append(ref)

    for finding in evidence.findings:
        if finding.evidence is not None:
            _add(finding.evidence)
    if snapshot is not None:
        _add(
            EvidenceRef(
                source="snapshot",
                query_ref=f"snapshots/v1/{snapshot.incident_id}/v{snapshot.snapshot_version}/manifest.json",
                window_start_ms=snapshot.horizons.meso.start_ms,
                window_end_ms=snapshot.horizons.micro.end_ms,
                sha256=snapshot.sha256,
            )
        )
    for cit in knowledge.citations:
        uri = cit.get("source_uri") or cit.get("doc_id")
        if uri:
            _add(EvidenceRef(source="qdrant", query_ref=str(uri)))
    return refs


def _deterministic_summary(req: InvestigationRequestV1, evidence: EvidenceBundleV1) -> str:
    if not evidence.findings:
        return req.summary or req.title or f"No verified anomalies detected for {req.incident_id}."
    top = evidence.rca_hypotheses[0] if evidence.rca_hypotheses else None
    top_str = (
        f" Top candidate: {top['root_asset_ref']} (confidence={top['confidence']})."
        if top
        else ""
    )
    return (
        f"Deterministic analysis for {req.incident_id}: "
        f"{len(evidence.findings)} anomaly findings detected.{top_str}"
    )


def build_incident_brief(
    req: InvestigationRequestV1,
    evidence: EvidenceBundleV1,
    knowledge: KnowledgeAnswerV1,
    *,
    snapshot: IncidentSnapshotV1 | None = None,
    llm: LLMClientPort | None = None,
    release_id: str | None = None,
) -> IncidentBriefV1:
    """Validate citations/evidence_refs and emit ``ok | degraded | abstain`` brief."""
    snapshot_id = evidence.snapshot_id or (
        snapshot.snapshot_id if snapshot is not None else f"snap-{req.incident_id}-v1"
    )
    verified_refs = _collect_verified_refs(snapshot, evidence, knowledge)

    feature_set_hash = evidence.ext.get("feature_set_hash")
    brief_ext: dict[str, object] = {}
    if feature_set_hash:
        brief_ext["feature_set_hash"] = feature_set_hash
    raw_staleness = evidence.ext.get("staleness_s")
    if isinstance(raw_staleness, dict) and raw_staleness:
        brief_ext["staleness_s"] = dict(raw_staleness)

    # Abstain when neither telemetry anomalies nor relevant runbooks exist.
    if not evidence.findings and knowledge.abstained:
        return IncidentBriefV1(
            incident_id=req.incident_id,
            snapshot_id=snapshot_id,
            status="abstain",
            rag_abstained=True,
            abstain_reason=knowledge.abstain_reason or "No anomalies or matching runbooks found.",
            summary=req.summary or req.title or f"Insufficient evidence for {req.incident_id}.",
            hypotheses=[],
            timeline=[],
            checklist=[],
            citations=[],
            evidence_refs=verified_refs,
            missing_data=evidence.missing_data,
            release_id=release_id,
            ext=brief_ext,
        )

    # Attempt optional LLM synthesis; any failure degrades safely to deterministic arimms_dp output.
    summary = _deterministic_summary(req, evidence)
    checklist = [] if knowledge.abstained else list(knowledge.action_checklist)
    worklog = summary
    status: str = "degraded"

    if llm is not None:
        try:
            llm_resp = llm.generate_structured(
                build_brief_messages(req, evidence, knowledge),
                json_schema=BRIEF_RESPONSE_JSON_SCHEMA,
                schema_name="incident_brief",
            )
            synth = llm_resp.parsed_json or {}
            cand_summary = str(synth.get("summary") or "").strip()
            if cand_summary:
                summary = cand_summary
            if isinstance(synth.get("checklist"), list) and not knowledge.abstained:
                llm_steps = [str(s).strip() for s in synth["checklist"] if str(s).strip()]
                if llm_steps:
                    checklist = llm_steps[:8]
            cand_worklog = str(synth.get("worklog_draft") or "").strip()
            if cand_worklog:
                worklog = cand_worklog
            brief_ext["llm_usage"] = {
                "prompt_tokens": _safe_nonneg_int(llm_resp.usage.prompt_tokens),
                "completion_tokens": _safe_nonneg_int(llm_resp.usage.completion_tokens),
            }
            brief_ext["llm_provider"] = llm_resp.provider
            brief_ext["llm_model"] = llm_resp.model
            # Filter any LLM-returned query refs against actually verified refs to block hallucination.
            if isinstance(synth.get("evidence_query_refs"), list) and synth["evidence_query_refs"]:
                allowed = {r.query_ref for r in verified_refs}
                requested = {str(x) for x in synth["evidence_query_refs"]}
                matched = [r for r in verified_refs if r.query_ref in requested and r.query_ref in allowed]
                if matched:
                    # Keep snapshot manifest reference attached for audit traceability.
                    manifest_refs = [r for r in verified_refs if "manifest.json" in r.query_ref]
                    verified_refs = [*matched, *[r for r in manifest_refs if r not in matched]]
            status = "ok"
        except Exception:
            status = "degraded"

    return IncidentBriefV1(
        incident_id=req.incident_id,
        snapshot_id=snapshot_id,
        status=status,  # type: ignore[arg-type]
        rag_abstained=bool(knowledge.abstained),
        abstain_reason=knowledge.abstain_reason if knowledge.abstained else None,
        summary=summary,
        hypotheses=evidence.rca_hypotheses,
        timeline=evidence.findings,
        checklist=checklist,
        citations=knowledge.citations,
        evidence_refs=verified_refs,
        missing_data=evidence.missing_data,
        worklog_draft=worklog,
        release_id=release_id,
        ext=brief_ext,
    )
