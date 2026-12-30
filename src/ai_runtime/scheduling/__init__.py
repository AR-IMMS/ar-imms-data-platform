"""Scheduling Proposal Agent package (deterministic solver + proactive consolidator + RAG/LLM)."""

from ai_runtime.scheduling.agent import (
    post_scheduling_callback,
    run_proactive_scan,
    run_proposal_request,
)
from ai_runtime.scheduling.consolidator import (
    ConsolidationBatch,
    ConsolidationConfig,
    consolidate_scan_batches,
)
from ai_runtime.scheduling.router import create_scheduling_app, create_scheduling_router
from ai_runtime.scheduling.solver import (
    HardGuardrailFn,
    ScoringWeights,
    SlotEvaluationResult,
    SlotScoreContext,
    SlotScorerFn,
    SolverOutput,
    compute_blast_radius_count,
    evaluate_slot,
    is_within_preferred_hours,
    solve_schedule,
)
from ai_runtime.scheduling.synthesizer import (
    SCHEDULING_SYNTHESIS_JSON_SCHEMA,
    GeminiSchedulingLLMProvider,
    LLMClientSchedulingAdapter,
    SchedulingKnowledgePort,
    SchedulingSynthesizerLLM,
    SynthesisResult,
    synthesize_proposal,
)

__all__ = [
    "ConsolidationBatch",
    "ConsolidationConfig",
    "GeminiSchedulingLLMProvider",
    "HardGuardrailFn",
    "LLMClientSchedulingAdapter",
    "SCHEDULING_SYNTHESIS_JSON_SCHEMA",
    "SchedulingKnowledgePort",
    "SchedulingSynthesizerLLM",
    "ScoringWeights",
    "SlotEvaluationResult",
    "SlotScoreContext",
    "SlotScorerFn",
    "SolverOutput",
    "SynthesisResult",
    "compute_blast_radius_count",
    "consolidate_scan_batches",
    "create_scheduling_app",
    "create_scheduling_router",
    "evaluate_slot",
    "is_within_preferred_hours",
    "post_scheduling_callback",
    "run_proactive_scan",
    "run_proposal_request",
    "solve_schedule",
    "synthesize_proposal",
]
