from __future__ import annotations

from fastapi import FastAPI

from ai_runtime.orchestrator import run_investigation
from contracts.investigation import IncidentBrief, InvestigationRequest

app = FastAPI(title="AR-IMMS AI Runtime", version="0.1.0")


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok", "service": "ai-runtime"}


@app.post("/v1/investigations", response_model=IncidentBrief)
def investigate(req: InvestigationRequest) -> IncidentBrief:
    return run_investigation(req)
