"""Read-only SRE Agent Harness and Operator Chat contracts (v1)."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

from contracts.common.base import VersionedModel
from contracts.common.evidence import EvidenceRef
from contracts.v1.llm import LLMUsage
from contracts.v1.orchestration import InvestigationBudgetV1, StopDecisionV1

ChatIntent = Literal[
    "incident_history",
    "incident_investigation",
    "metric_health_check",
    "runbook_guidance",
    "topology_impact",
    "general_qa",
]


class ToolPolicyV1(BaseModel):
    """Per-tool safety and resource guardrail enforced by ``PreToolHook``/``PostToolHook``."""

    access_mode: Literal["read_only"] = "read_only"
    required_permissions: list[str] = Field(default_factory=list)
    requires_asset_scope: bool = False
    max_calls_per_run: int = Field(default=6, ge=1, le=20)
    timeout_s: float = Field(default=15.0, gt=0.0, le=60.0)
    max_output_chars: int = Field(default=8_000, ge=500, le=64_000)


class ToolContextV1(BaseModel):
    """Execution scope attached to every tool invocation inside the Harness."""

    run_id: str = Field(..., min_length=1)
    actor_id: str = Field(default="system", min_length=1)
    actor_role: str = Field(default="OPERATOR", min_length=1)
    allowed_asset_refs: list[str] | None = None
    allowed_permissions: list[str] = Field(default_factory=list)
    default_lookback_days: int = Field(default=30, ge=1, le=365)
    deadline_ts: float


class ToolResultV1(BaseModel):
    """Normalized tool output or structured error returned to the model ledger."""

    call_id: str
    tool_name: str
    ok: bool
    data: Any = None
    error_code: Literal[
        "INVALID_ARGS",
        "POLICY_DENIED",
        "TIMEOUT",
        "UPSTREAM_ERROR",
        "NO_DATA",
    ] | None = None
    error_message: str | None = None
    missing_metrics: list[str] = Field(default_factory=list)
    evidence_refs: list[EvidenceRef] = Field(default_factory=list)
    truncated: bool = False
    duration_ms: int = Field(default=0, ge=0)


class HarnessStepLogV1(BaseModel):
    """Structured audit log entry for one step executed by ``SreAgentHarness``."""

    step_index: int = Field(..., ge=0)
    phase: Literal["intent_route", "llm_think", "tool_call", "compaction", "finalize"]
    tool_name: str | None = None
    tool_args_redacted: dict[str, Any] | None = None
    ok: bool = True
    summary: str
    tokens_delta: int = Field(default=0, ge=0)
    duration_ms: int = Field(default=0, ge=0)
    timestamp: str


class HarnessEventV1(BaseModel):
    """Typed lifecycle event emitted by the Harness for SSE progress streaming."""

    event: Literal[
        "run_start",
        "turn_start",
        "thinking.delta",
        "tool_start",
        "tool_end",
        "answer.delta",
        "compaction",
        "turn_end",
        "run_end",
    ]
    run_id: str
    step_index: int = Field(default=0, ge=0)
    summary: str = ""
    payload: dict[str, Any] = Field(default_factory=dict)
    timestamp: str


class ChatHistoryMessageV1(BaseModel):
    """Trimmed prior conversation turn forwarded from ``core-backend``."""

    role: Literal["user", "assistant"]
    content: str = Field(..., max_length=8000)


class ChatRequestV1(VersionedModel):
    """Stateless chat execution request sent by ``core-backend`` to ``sre-agent``."""

    run_id: str = Field(..., min_length=1)
    session_id: str = Field(..., min_length=1)
    message: str = Field(..., min_length=1, max_length=4000)
    history: list[ChatHistoryMessageV1] = Field(default_factory=list)
    actor_id: str = Field(default="operator", min_length=1)
    actor_role: str = Field(default="OPERATOR", min_length=1)
    allowed_asset_refs: list[str] | None = None
    allowed_permissions: list[str] = Field(default_factory=list)
    context_hints: dict[str, Any] = Field(default_factory=dict)
    event_callback_url: str | None = None
    budget: InvestigationBudgetV1 = Field(
        default_factory=lambda: InvestigationBudgetV1(
            max_rounds=3,
            max_steps=8,
            max_tool_calls=10,
            deadline_seconds=45,
        )
    )


class ChatResponseV1(VersionedModel):
    """Grounded read-only chat response produced by ``SreAgentHarness``."""

    run_id: str
    session_id: str
    detected_intent: ChatIntent
    status: Literal["ok", "degraded", "abstain"]
    answer: str
    evidence_refs: list[EvidenceRef] = Field(default_factory=list)
    citations: list[dict[str, Any]] = Field(default_factory=list)
    missing_data: list[str] = Field(default_factory=list)
    step_ledger: list[HarnessStepLogV1] = Field(default_factory=list)
    stop_decision: StopDecisionV1
    usage: LLMUsage = Field(default_factory=LLMUsage)
