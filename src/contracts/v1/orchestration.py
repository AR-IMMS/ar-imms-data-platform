"""Orchestration budget, stop policy, metric availability, and durable job contracts (v1)."""

from __future__ import annotations

from typing import Any, Literal, Protocol

from pydantic import BaseModel, Field

StopReason = Literal[
    "SUFFICIENT_EVIDENCE",
    "NO_NEW_INFORMATION",
    "BUDGET_MAX_ROUNDS",
    "BUDGET_MAX_STEPS",
    "BUDGET_MAX_TOOL_CALLS",
    "BUDGET_MAX_TOKENS",
    "DEADLINE_EXCEEDED",
    "MODEL_CONCLUDED",
]


class InvestigationBudgetV1(BaseModel):
    """Adaptive resource and quality thresholds governing an agentic run."""

    max_rounds: int = Field(default=4, ge=1, le=8)
    max_steps: int = Field(default=10, ge=1, le=20)
    max_tool_calls: int = Field(default=16, ge=1, le=40)
    max_total_tokens: int = Field(default=32_000, ge=1000)
    deadline_seconds: int = Field(default=90, ge=1, le=300)
    min_confidence_to_stop: float = Field(default=0.78, ge=0.0, le=1.0)
    min_corroborated_signals: int = Field(default=2, ge=1)


class StopDecisionV1(BaseModel):
    """Explicit stopping verdict emitted by the orchestrator after each turn."""

    should_stop: bool
    reason: StopReason
    current_confidence: float = Field(default=0.0, ge=0.0, le=1.0)
    corroborated_signal_types: list[str] = Field(default_factory=list)
    rounds_used: int = Field(default=0, ge=0)
    tool_calls_used: int = Field(default=0, ge=0)
    tokens_used: int = Field(default=0, ge=0)
    elapsed_ms: int = Field(default=0, ge=0)


class MetricAvailabilityV1(BaseModel):
    """Per-metric availability status so AI explicitly notes missing telemetry."""

    metric_name: str = Field(..., min_length=1)
    group: str = Field(default="default", min_length=1)
    status: Literal["present", "missing_no_series", "query_error"]
    series_count: int = Field(default=0, ge=0)
    note: str | None = None


JobStatus = Literal["QUEUED", "RUNNING", "CALLBACK_PENDING", "COMPLETED", "FAILED"]


class InvestigationJobV1(BaseModel):
    """Durable background investigation job record (MongoDB or in-memory)."""

    job_id: str = Field(..., min_length=1)
    incident_id: str = Field(..., min_length=1)
    status: JobStatus = "QUEUED"
    attempts: int = Field(default=0, ge=0)
    max_attempts: int = Field(default=3, ge=1)
    request_payload: dict[str, Any] = Field(default_factory=dict)
    callback_url: str | None = None
    callback_payload: dict[str, Any] | None = None
    last_error: str | None = None
    created_at: str
    updated_at: str
    lease_until: str | None = None


class InvestigationJobStorePort(Protocol):
    """Persistence boundary keeping ``ai_runtime`` decoupled from storage drivers."""

    def enqueue(self, job: InvestigationJobV1) -> InvestigationJobV1: ...

    def claim_next(
        self,
        worker_id: str,
        *,
        lease_seconds: int = 120,
    ) -> InvestigationJobV1 | None: ...

    def claim_by_id(
        self,
        job_id: str,
        worker_id: str,
        *,
        lease_seconds: int = 120,
    ) -> InvestigationJobV1 | None: ...

    def mark_callback_pending(
        self,
        job_id: str,
        payload: dict[str, Any],
        *,
        expected_attempts: int | None = None,
    ) -> None: ...

    def mark_completed(
        self,
        job_id: str,
        *,
        expected_attempts: int | None = None,
    ) -> None: ...

    def mark_failed(
        self,
        job_id: str,
        error: str,
        *,
        requeue: bool = False,
        expected_attempts: int | None = None,
    ) -> None: ...

    def get(self, job_id: str) -> InvestigationJobV1 | None: ...
