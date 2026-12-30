"""Grounded RAG + LLM rationale/checklist synthesizer with explicit deterministic fallback."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Protocol, Sequence
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from ai_runtime.scheduling.solver import SolverOutput, parse_utc, resolve_dc_zone
from contracts.v1 import LLMClientPort, LLMMessage
from contracts.v1.scheduling import (
    ChecklistDraftItemV1,
    FallbackReasonCode,
    ProposalCitationV1,
    ProposalUrgency,
    SynthesisMode,
)

_CODE_FENCE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.IGNORECASE)

_FALLBACK_NOTICES: dict[FallbackReasonCode, str] = {
    FallbackReasonCode.LLM_NOT_CONFIGURED: (
        "[CẢNH BÁO: LLM chưa được cấu hình — cần cung cấp GEMINI_API_KEY để kích hoạt phân tích AI. "
        "Các khung giờ đề xuất bên dưới chỉ được tính bởi bộ giải quy tắc cứng (Change Freeze / N+1), "
        "KHÔNG phải phân tích hoặc suy luận từ LLM.]"
    ),
    FallbackReasonCode.LLM_UNAVAILABLE: (
        "[CẢNH BÁO: LLM tạm thời không khả dụng — vui lòng kiểm tra GEMINI_API_KEY hoặc kết nối Gemini API. "
        "Các khung giờ đề xuất bên dưới chỉ được tính bởi bộ giải quy tắc cứng (Change Freeze / N+1), "
        "KHÔNG phải phân tích hoặc suy luận từ LLM.]"
    ),
    FallbackReasonCode.LLM_INVALID_OUTPUT: (
        "[CẢNH BÁO: Phản hồi từ LLM không hợp lệ — hệ thống đã tự động chuyển về chế độ quy tắc cứng. "
        "Vui lòng kiểm tra cấu hình model hoặc thử lại; các khung giờ bên dưới chỉ dựa trên bộ giải quy tắc cứng.]"
    ),
}


class SchedulingKnowledgePort(Protocol):
    """Subset of KnowledgeRetriever.answer() used for scheduling runbook grounding."""

    def answer(
        self,
        query: str,
        *,
        asset_type: str | None = None,
        service: str | None = None,
        env: str | None = "prod",
        as_of_iso: str | None = None,
        limit: int = 5,
    ) -> Any: ...


class SchedulingSynthesizerLLM(Protocol):
    """LLM protocol for generating grounded maintenance rationale & checklist."""

    def synthesize_scheduling(self, prompt_payload: dict[str, Any]) -> dict[str, Any]: ...


SCHEDULING_SYNTHESIS_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["rationale", "checklist_draft"],
    "properties": {
        "rationale": {"type": "string"},
        "checklist_draft": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["title", "runbook_ref"],
                "properties": {
                    "title": {"type": "string"},
                    "runbook_ref": {"type": ["string", "null"]},
                },
            },
        },
    },
}


class LLMClientSchedulingAdapter:
    """Adapts any ``LLMClientPort`` provider to ``SchedulingSynthesizerLLM``."""

    def __init__(self, llm: LLMClientPort) -> None:
        self._llm = llm

    def synthesize_scheduling(self, prompt_payload: dict[str, Any]) -> dict[str, Any]:
        system = (
            "You are a Data Center Maintenance Scheduling assistant. "
            "Synthesize ONLY from the verified solver slots and RAG runbook citations below. "
            "Never invent times, asset IDs, or runbooks. "
            'Return strict JSON: {"rationale": str, "checklist_draft": [{"title": str, "runbook_ref": str|null}]}.'
        )
        messages = [
            LLMMessage(role="system", content=system),
            LLMMessage(
                role="user",
                content=f"VERIFIED_SCHEDULING_CONTEXT:\n{json.dumps(prompt_payload, ensure_ascii=False)}",
            ),
        ]
        resp = self._llm.generate_structured(
            messages,
            json_schema=SCHEDULING_SYNTHESIS_JSON_SCHEMA,
            schema_name="scheduling_synthesis",
            temperature=0.1,
        )
        if isinstance(resp.parsed_json, dict):
            return resp.parsed_json
        text = _CODE_FENCE_RE.sub("", (resp.content or "").strip()).strip()
        if not text:
            raise ValueError("LLM returned empty scheduling synthesis response")
        parsed = json.loads(text)
        if not isinstance(parsed, dict):
            raise ValueError("LLM returned non-object JSON")
        return parsed


class GeminiSchedulingLLMProvider:
    """Gemini JSON REST synthesizer for scheduling rationale & checklist (never logs API key)."""

    def __init__(
        self,
        api_key: str,
        *,
        model: str = "gemini-2.5-flash",
        timeout_s: float = 15.0,
    ) -> None:
        if not api_key or not api_key.strip():
            raise ValueError("Gemini API key is required")
        self._api_key = api_key.strip()
        self.model = model
        self.timeout_s = timeout_s

    def synthesize_scheduling(self, prompt_payload: dict[str, Any]) -> dict[str, Any]:
        prompt = (
            "You are a Data Center Maintenance Scheduling assistant. "
            "Synthesize ONLY from the verified solver slots and RAG runbook citations below. "
            "Never invent times, asset IDs, or runbooks. "
            'Return strict JSON: {"rationale": str, "checklist_draft": [{"title": str, "runbook_ref": str|null}]}.\n\n'
            f"VERIFIED_SCHEDULING_CONTEXT:\n{json.dumps(prompt_payload, ensure_ascii=False)}"
        )
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{self.model}:generateContent"
        )
        body = json.dumps({
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {
                "temperature": 0.1,
                "responseMimeType": "application/json",
            },
        }).encode("utf-8")
        http_req = Request(
            url,
            data=body,
            headers={
                "Content-Type": "application/json",
                "x-goog-api-key": self._api_key,
            },
            method="POST",
        )
        try:
            with urlopen(http_req, timeout=self.timeout_s) as resp:  # noqa: S310
                data = json.loads(resp.read().decode("utf-8"))
        except HTTPError as exc:
            raise RuntimeError(f"Gemini API HTTP {exc.code}") from None
        except URLError as exc:
            raise RuntimeError(f"Gemini API network error: {type(exc.reason).__name__}") from None

        candidates = data.get("candidates") or []
        if not candidates:
            raise RuntimeError("Gemini API returned zero candidates")
        parts = candidates[0].get("content", {}).get("parts") or []
        text = "".join(str(p.get("text", "")) for p in parts).strip()
        text = _CODE_FENCE_RE.sub("", text).strip()
        parsed = json.loads(text)
        if not isinstance(parsed, dict):
            raise ValueError("Gemini API returned non-object JSON")
        return parsed


@dataclass(frozen=True, slots=True)
class SynthesisResult:
    synthesis_mode: SynthesisMode
    fallback_reason_code: FallbackReasonCode | None
    rationale: str | None
    checklist_draft: list[ChecklistDraftItemV1]
    citations: list[ProposalCitationV1]


def _retrieve_rag_context(
    retriever: SchedulingKnowledgePort | None,
    *,
    target_asset_refs: Sequence[str],
    context_hint: str | None,
) -> tuple[list[ProposalCitationV1], list[str]]:
    if retriever is None:
        return [], []
    query_parts = [*(ref.replace("asset:", "") for ref in target_asset_refs[:5])]
    if context_hint:
        query_parts.append(context_hint)
    query = "maintenance checklist " + " ".join(query_parts)
    try:
        answer = retriever.answer(query)
    except Exception:
        return [], []

    if getattr(answer, "abstained", True):
        return [], []

    citations: list[ProposalCitationV1] = []
    for raw in getattr(answer, "citations", []) or []:
        source_id = str(raw.get("doc_id") or raw.get("chunk_id") or "").strip()
        title = str(raw.get("title") or source_id).strip()
        if not source_id:
            continue
        excerpt_raw = raw.get("section") or raw.get("source_uri")
        citations.append(
            ProposalCitationV1(
                source_id=source_id,
                title=title or source_id,
                excerpt=str(excerpt_raw) if excerpt_raw else None,
            )
        )
    steps = [
        str(s).strip()
        for s in (getattr(answer, "action_checklist", []) or [])
        if str(s).strip()
    ]
    return citations[:10], steps[:6]


def _build_deterministic_rationale(
    *,
    reason_code: FallbackReasonCode,
    solver_output: SolverOutput,
    target_asset_refs: Sequence[str],
    urgency: ProposalUrgency,
    dc_timezone: str,
    context_hint: str | None,
) -> str:
    notice = _FALLBACK_NOTICES[reason_code]
    top = solver_output.candidate_slots[0]
    zone = resolve_dc_zone(dc_timezone)
    local_start = parse_utc(top.starts_at_utc).astimezone(zone).strftime("%Y-%m-%d %H:%M")
    local_end = parse_utc(top.ends_at_utc).astimezone(zone).strftime("%H:%M")
    warnings_note = (
        f"; {len(top.soft_warnings)} soft warning(s)"
        if top.soft_warnings
        else "; 0 soft warnings"
    )
    batch_note = (
        f"; batch consolidated: {', '.join(top.batch_consolidated_ids)}"
        if top.batch_consolidated_ids
        else ""
    )
    hint_note = f" Context: {context_hint}." if context_hint else ""
    body = (
        f"Slot #1 ({local_start}-{local_end} {dc_timezone}, score={top.score}, "
        f"urgency={urgency.value}, targets={len(target_asset_refs)}, "
        f"blast_radius={top.blast_radius_count}{warnings_note}{batch_note}).{hint_note}"
    )
    return f"{notice} {body}"[:4000]


def _build_deterministic_checklist(
    *,
    target_asset_refs: Sequence[str],
    rag_steps: Sequence[str],
    citations: Sequence[ProposalCitationV1],
) -> list[ChecklistDraftItemV1]:
    first_ref = citations[0].source_id if citations else None
    items: list[ChecklistDraftItemV1] = [
        ChecklistDraftItemV1(
            step_id="step-1",
            title=f"Verify N+1 redundancy & pre-change health on {', '.join(target_asset_refs[:3])}",
            runbook_ref=first_ref,
        ),
        ChecklistDraftItemV1(
            step_id="step-2",
            title="Confirm active Maintenance Window alert suppression before starting work",
            runbook_ref=None,
        ),
    ]
    idx = 3
    for step in rag_steps[:4]:
        items.append(
            ChecklistDraftItemV1(
                step_id=f"step-{idx}",
                title=step[:500],
                runbook_ref=first_ref,
            )
        )
        idx += 1
    items.append(
        ChecklistDraftItemV1(
            step_id=f"step-{idx}",
            title="Validate post-maintenance telemetry & close Maintenance Window to trigger reconciliation",
            runbook_ref=None,
        )
    )
    return items


def synthesize_proposal(
    *,
    solver_output: SolverOutput,
    target_asset_refs: Sequence[str],
    urgency: ProposalUrgency,
    dc_timezone: str,
    context_hint: str | None = None,
    retriever: SchedulingKnowledgePort | None = None,
    llm: SchedulingSynthesizerLLM | None = None,
) -> SynthesisResult:
    """Synthesize rationale, checklist, and citations or emit explicit fallback warning."""
    if solver_output.abstained or not solver_output.candidate_slots:
        return SynthesisResult(
            synthesis_mode=SynthesisMode.ABSTAINED,
            fallback_reason_code=None,
            rationale=solver_output.abstain_reason,
            checklist_draft=[],
            citations=[],
        )

    citations, rag_steps = _retrieve_rag_context(
        retriever,
        target_asset_refs=target_asset_refs,
        context_hint=context_hint,
    )

    if llm is None:
        return SynthesisResult(
            synthesis_mode=SynthesisMode.DETERMINISTIC_FALLBACK,
            fallback_reason_code=FallbackReasonCode.LLM_NOT_CONFIGURED,
            rationale=_build_deterministic_rationale(
                reason_code=FallbackReasonCode.LLM_NOT_CONFIGURED,
                solver_output=solver_output,
                target_asset_refs=target_asset_refs,
                urgency=urgency,
                dc_timezone=dc_timezone,
                context_hint=context_hint,
            ),
            checklist_draft=_build_deterministic_checklist(
                target_asset_refs=target_asset_refs,
                rag_steps=rag_steps,
                citations=citations,
            ),
            citations=citations,
        )

    zone = resolve_dc_zone(dc_timezone)
    prompt_payload = {
        "urgency": urgency.value,
        "dc_timezone": dc_timezone,
        "target_asset_refs": list(target_asset_refs),
        "context_hint": context_hint,
        "candidate_slots": [
            {
                "slot_index": s.slot_index,
                "local_start": parse_utc(s.starts_at_utc).astimezone(zone).isoformat(),
                "local_end": parse_utc(s.ends_at_utc).astimezone(zone).isoformat(),
                "score": s.score,
                "blast_radius_count": s.blast_radius_count,
                "soft_warnings": [w.code.value for w in s.soft_warnings],
                "batch_consolidated_ids": s.batch_consolidated_ids,
            }
            for s in solver_output.candidate_slots
        ],
        "rag_citations": [c.model_dump() for c in citations],
        "rag_steps": list(rag_steps),
    }

    try:
        raw = llm.synthesize_scheduling(prompt_payload)
    except (ValueError, json.JSONDecodeError):
        reason_code = FallbackReasonCode.LLM_INVALID_OUTPUT
        return SynthesisResult(
            synthesis_mode=SynthesisMode.DETERMINISTIC_FALLBACK,
            fallback_reason_code=reason_code,
            rationale=_build_deterministic_rationale(
                reason_code=reason_code,
                solver_output=solver_output,
                target_asset_refs=target_asset_refs,
                urgency=urgency,
                dc_timezone=dc_timezone,
                context_hint=context_hint,
            ),
            checklist_draft=_build_deterministic_checklist(
                target_asset_refs=target_asset_refs,
                rag_steps=rag_steps,
                citations=citations,
            ),
            citations=citations,
        )
    except Exception:
        reason_code = FallbackReasonCode.LLM_UNAVAILABLE
        return SynthesisResult(
            synthesis_mode=SynthesisMode.DETERMINISTIC_FALLBACK,
            fallback_reason_code=reason_code,
            rationale=_build_deterministic_rationale(
                reason_code=reason_code,
                solver_output=solver_output,
                target_asset_refs=target_asset_refs,
                urgency=urgency,
                dc_timezone=dc_timezone,
                context_hint=context_hint,
            ),
            checklist_draft=_build_deterministic_checklist(
                target_asset_refs=target_asset_refs,
                rag_steps=rag_steps,
                citations=citations,
            ),
            citations=citations,
        )

    if not isinstance(raw, dict):
        reason_code = FallbackReasonCode.LLM_INVALID_OUTPUT
        return SynthesisResult(
            synthesis_mode=SynthesisMode.DETERMINISTIC_FALLBACK,
            fallback_reason_code=reason_code,
            rationale=_build_deterministic_rationale(
                reason_code=reason_code,
                solver_output=solver_output,
                target_asset_refs=target_asset_refs,
                urgency=urgency,
                dc_timezone=dc_timezone,
                context_hint=context_hint,
            ),
            checklist_draft=_build_deterministic_checklist(
                target_asset_refs=target_asset_refs,
                rag_steps=rag_steps,
                citations=citations,
            ),
            citations=citations,
        )

    rationale = str(raw.get("rationale") or "").strip()
    if not rationale:
        reason_code = FallbackReasonCode.LLM_INVALID_OUTPUT
        return SynthesisResult(
            synthesis_mode=SynthesisMode.DETERMINISTIC_FALLBACK,
            fallback_reason_code=reason_code,
            rationale=_build_deterministic_rationale(
                reason_code=reason_code,
                solver_output=solver_output,
                target_asset_refs=target_asset_refs,
                urgency=urgency,
                dc_timezone=dc_timezone,
                context_hint=context_hint,
            ),
            checklist_draft=_build_deterministic_checklist(
                target_asset_refs=target_asset_refs,
                rag_steps=rag_steps,
                citations=citations,
            ),
            citations=citations,
        )

    valid_citation_ids = {c.source_id for c in citations}
    checklist: list[ChecklistDraftItemV1] = []
    raw_items = raw.get("checklist_draft") or raw.get("checklist") or []
    if isinstance(raw_items, list):
        for idx, item in enumerate(raw_items[:12], start=1):
            if isinstance(item, dict):
                title = str(item.get("title") or "").strip()
                raw_ref = item.get("runbook_ref")
                verified_ref = (
                    str(raw_ref)[:512]
                    if raw_ref and str(raw_ref) in valid_citation_ids
                    else None
                )
                if title:
                    checklist.append(
                        ChecklistDraftItemV1(
                            step_id=f"step-{idx}",
                            title=title[:500],
                            runbook_ref=verified_ref,
                        )
                    )
            elif isinstance(item, str) and item.strip():
                checklist.append(
                    ChecklistDraftItemV1(
                        step_id=f"step-{idx}",
                        title=item.strip()[:500],
                        runbook_ref=citations[0].source_id if citations else None,
                    )
                )

    if not checklist:
        checklist = _build_deterministic_checklist(
            target_asset_refs=target_asset_refs,
            rag_steps=rag_steps,
            citations=citations,
        )

    return SynthesisResult(
        synthesis_mode=SynthesisMode.LLM_RAG,
        fallback_reason_code=None,
        rationale=rationale[:4000],
        checklist_draft=checklist,
        citations=citations,
    )
