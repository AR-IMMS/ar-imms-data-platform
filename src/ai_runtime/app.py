"""FastAPI factory for AR-IMMS read-only AI Runtime (:8090).

Kept strictly free of ``storage.store`` imports so ``import-linter`` enforces
the read-only AI boundary. For full LGTM/R2 snapshot serving, launch via
``snapshot_builder.server:app`` which injects ``StoreBackedSnapshotProvider``.
"""

from __future__ import annotations

import json
import os
from urllib.request import Request, urlopen

from fastapi import FastAPI

from ai_runtime.llm import BriefSynthesizerLLM, GeminiLLMProvider
from ai_runtime.orchestrator import run_investigation
from contracts.v1 import IncidentBriefV1, InvestigationRequestV1, SnapshotProviderPort
from knowledge.retriever import KnowledgeRetriever


def _post_callback(url: str, brief: IncidentBriefV1) -> None:
    headers = {"Content-Type": "application/json"}
    token = os.environ.get("MONITORING_SRE_AGENT_TOKEN", "").strip()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    body = json.dumps(brief.model_dump(by_alias=True)).encode("utf-8")
    cb_req = Request(url, data=body, headers=headers, method="POST")
    with urlopen(cb_req, timeout=15.0):  # noqa: S310
        pass


def create_app(
    *,
    snapshot_provider: SnapshotProviderPort | None = None,
    retriever: KnowledgeRetriever | None = None,
    llm: BriefSynthesizerLLM | None = None,
) -> FastAPI:
    """Create a FastAPI instance with optional injected dependencies."""
    service = FastAPI(title="AR-IMMS AI Runtime", version="0.2.0")

    @service.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok", "service": "ai-runtime"}

    @service.post("/v1/investigations", response_model=IncidentBriefV1)
    def investigate(req: InvestigationRequestV1) -> IncidentBriefV1:
        active_retriever = retriever or KnowledgeRetriever(
            qdrant_url=os.environ.get("QDRANT_URL", "http://127.0.0.1:6333")
        )
        active_llm = llm
        if active_llm is None:
            api_key = os.environ.get("GEMINI_API_KEY", "").strip()
            if api_key:
                active_llm = GeminiLLMProvider(
                    api_key, model=os.environ.get("GEMINI_MODEL", "gemini-2.5-flash")
                )

        brief = run_investigation(
            req,
            snapshot_provider=snapshot_provider,
            retriever=active_retriever,
            llm=active_llm,
            release_id=os.environ.get("ARIMMS_RELEASE_ID") or None,
        )
        if req.callback_url:
            try:
                _post_callback(req.callback_url, brief)
            except Exception:
                # Return the brief even when optional webhook callback fails.
                pass
        return brief

    return service


app = create_app()
