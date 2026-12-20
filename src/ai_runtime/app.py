from __future__ import annotations

from fastapi import FastAPI

from ai_runtime.orchestrator import run_investigation
from contracts.v1 import IncidentBriefV1, InvestigationRequestV1

app = FastAPI(title="AR-IMMS AI Runtime", version="0.1.0")


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok", "service": "ai-runtime"}


@app.post("/v1/investigations", response_model=IncidentBriefV1)
def investigate(req: InvestigationRequestV1) -> IncidentBriefV1:
    return run_investigation(req)
