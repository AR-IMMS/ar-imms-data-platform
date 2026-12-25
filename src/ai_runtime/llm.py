"""LLM synthesizer protocol and Gemini 2.5 Flash REST provider (strictly grounded)."""

from __future__ import annotations

import json
import math
import re
from typing import Any, Protocol
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from contracts.v1 import EvidenceBundleV1, InvestigationRequestV1, KnowledgeAnswerV1

_CODE_FENCE_RE = re.compile(r"^```(?:json)?\s*|\s*```$", re.IGNORECASE)


class BriefSynthesizerLLM(Protocol):
    """Synthesizes a concise brief JSON object from verified engine & RAG outputs."""

    def synthesize(
        self,
        req: InvestigationRequestV1,
        evidence: EvidenceBundleV1,
        knowledge: KnowledgeAnswerV1,
    ) -> dict[str, Any]: ...


class NoopLLMProvider:
    """Signals that no LLM is configured so BriefBuilder emits deterministic output."""

    def synthesize(
        self,
        req: InvestigationRequestV1,
        evidence: EvidenceBundleV1,
        knowledge: KnowledgeAnswerV1,
    ) -> dict[str, Any]:
        _ = (req, evidence, knowledge)
        raise RuntimeError("LLM synthesizer not configured")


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


class GeminiLLMProvider:
    """Calls Gemini ``generateContent`` with strict JSON output and zero secret logging."""

    def __init__(
        self,
        api_key: str,
        *,
        model: str = "gemini-2.5-flash",
        timeout_s: float = 25.0,
    ) -> None:
        if not api_key or not api_key.strip():
            raise ValueError("Gemini API key is required")
        self._api_key = api_key.strip()
        self.model = model
        self.timeout_s = timeout_s

    def synthesize(
        self,
        req: InvestigationRequestV1,
        evidence: EvidenceBundleV1,
        knowledge: KnowledgeAnswerV1,
    ) -> dict[str, Any]:
        """Generate grounded summary, checklist, and worklog draft from verified evidence."""
        prompt = _build_prompt(req, evidence, knowledge)
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{self.model}:generateContent?key={self._api_key}"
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
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urlopen(http_req, timeout=self.timeout_s) as resp:  # noqa: S310
                data = json.loads(resp.read().decode("utf-8"))
        except HTTPError as exc:
            # Never embed request URL (contains API key) in raised exception messages.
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
            raise RuntimeError("Gemini API returned non-object JSON")
        usage = data.get("usageMetadata")
        if isinstance(usage, dict):
            parsed["_usage"] = {
                "prompt_tokens": _safe_nonneg_int(usage.get("promptTokenCount")),
                "completion_tokens": _safe_nonneg_int(usage.get("candidatesTokenCount")),
            }
        return parsed


def _build_prompt(
    req: InvestigationRequestV1,
    evidence: EvidenceBundleV1,
    knowledge: KnowledgeAnswerV1,
) -> str:
    payload = {
        "incident_id": req.incident_id,
        "title": req.title,
        "snapshot_id": evidence.snapshot_id,
        "findings": [f.model_dump(by_alias=True) for f in evidence.findings[:12]],
        "rca_hypotheses": evidence.rca_hypotheses[:3],
        "missing_data": evidence.missing_data[:10],
        "rag_abstained": knowledge.abstained,
        "rag_citations": knowledge.citations[:5],
        "rag_checklist": knowledge.action_checklist[:6],
    }
    return (
        "You are a read-only Data Center SRE assistant. "
        "Synthesize ONLY from the provided verified JSON evidence and cited runbooks. "
        "Never invent assets, metrics, PDU/power links, or ungrounded citations. "
        "Return strict JSON with keys: "
        '{"summary": str, "checklist": list[str], "worklog_draft": str, "evidence_query_refs": list[str]}.\n\n'
        f"VERIFIED_EVIDENCE:\n{json.dumps(payload, ensure_ascii=False)}"
    )
