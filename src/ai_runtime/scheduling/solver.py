"""Deterministic interval scanner and guardrail solver for Scheduling Proposal Agent."""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from contracts.v1.scheduling import (
    CandidateSlotV1,
    GraphEdgeKind,
    GuardrailFindingCode,
    GuardrailFindingV1,
    GuardrailSeverity,
    PreferredHourWindowV1,
    ProposalUrgency,
    SchedulingDispatchFreezeV1,
    SchedulingDispatchGraphSnapshotV1,
    SchedulingDispatchPolicyV1,
    SchedulingDispatchWindowV1,
    WindowStatusFilter,
)

DEFAULT_STEP_MINUTES = 15
DEFAULT_MIN_SLOT_SPACING_MINUTES = 30
MAX_SCAN_STEPS = 2880


@dataclass(frozen=True, slots=True)
class ScoringWeights:
    """Configurable weights for deterministic slot ranking (extensible without touching solver)."""

    base_score: float = 100.0
    soft_warning_penalty: float = 20.0
    blast_radius_penalty: float = 2.0
    batch_consolidation_bonus: float = 15.0
    preferred_hour_bonus: float = 25.0
    urgent_earliness_max_bonus: float = 30.0


@dataclass(frozen=True, slots=True)
class SlotScoreContext:
    """Internal Silver context passed to built-in and extension scorers/guardrails."""

    starts_at_utc: datetime
    ends_at_utc: datetime
    search_from_utc: datetime
    search_to_utc: datetime
    urgency: ProposalUrgency
    soft_warnings: tuple[GuardrailFindingV1, ...]
    blast_radius_count: int
    batch_consolidated_ids: tuple[str, ...]
    within_preferred_hours: bool
    target_asset_refs: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class SlotEvaluationResult:
    starts_at_utc: datetime
    ends_at_utc: datetime
    hard_blocks: tuple[GuardrailFindingV1, ...]
    soft_warnings: tuple[GuardrailFindingV1, ...]
    blast_radius_count: int
    within_preferred_hours: bool


@dataclass(frozen=True, slots=True)
class SolverOutput:
    abstained: bool
    candidate_slots: list[CandidateSlotV1]
    abstain_reason: str | None
    blocking_summary: dict[str, list[str]] = field(default_factory=dict)
    evaluated_slot_count: int = 0


SlotScorerFn = Callable[[SlotScoreContext], float]
HardGuardrailFn = Callable[[SlotScoreContext], Sequence[GuardrailFindingV1]]


def parse_utc(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def format_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def resolve_dc_zone(dc_timezone: str) -> ZoneInfo | timezone:
    try:
        return ZoneInfo(dc_timezone)
    except ZoneInfoNotFoundError:
        return timezone(timedelta(hours=7))


def _intervals_overlap(
    a_start: datetime,
    a_end: datetime,
    b_start: datetime,
    b_end: datetime,
) -> bool:
    return a_start < b_end and a_end > b_start


def is_within_preferred_hours(
    starts_at_utc: datetime,
    ends_at_utc: datetime,
    preferred_hours: Sequence[PreferredHourWindowV1],
    dc_timezone: str,
) -> bool:
    """Check preferred hours using JS/core-backend day_of_week convention (0=Sun..6=Sat)."""
    if not preferred_hours:
        return False
    zone = resolve_dc_zone(dc_timezone)
    start_local = starts_at_utc.astimezone(zone)
    end_local = ends_at_utc.astimezone(zone)
    if start_local.date() != end_local.date():
        return False

    js_day = (start_local.weekday() + 1) % 7
    start_hhmm = start_local.strftime("%H:%M")
    end_hhmm = end_local.strftime("%H:%M")
    return any(
        slot.day_of_week == js_day
        and start_hhmm >= slot.start_hhmm
        and end_hhmm <= slot.end_hhmm
        for slot in preferred_hours
    )


def compute_blast_radius_count(
    target_asset_refs: Sequence[str],
    graph_snapshot: SchedulingDispatchGraphSnapshotV1,
) -> int:
    """Count unique downstream impacted nodes via runs_on/depends_on/powered_by/cooled_by."""
    target_set = set(target_asset_refs)
    if not target_set:
        return 0

    dependents_by_provider: dict[str, list[str]] = defaultdict(list)
    for edge in graph_snapshot.edges:
        if edge.kind in {
            GraphEdgeKind.RUNS_ON,
            GraphEdgeKind.DEPENDS_ON,
            GraphEdgeKind.POWERED_BY,
            GraphEdgeKind.COOLED_BY,
        }:
            dependents_by_provider[edge.dst_ref].append(edge.src_ref)

    visited = set(target_set)
    queue: deque[str] = deque(target_set)
    downstream: set[str] = set()
    while queue:
        current = queue.popleft()
        for dep in dependents_by_provider.get(current, ()):
            if dep not in visited:
                visited.add(dep)
                downstream.add(dep)
                queue.append(dep)
    return len(downstream)


def evaluate_slot(
    *,
    starts_at_utc: datetime,
    ends_at_utc: datetime,
    target_asset_refs: Sequence[str],
    graph_snapshot: SchedulingDispatchGraphSnapshotV1,
    active_freezes: Sequence[SchedulingDispatchFreezeV1],
    existing_windows: Sequence[SchedulingDispatchWindowV1],
    policy: SchedulingDispatchPolicyV1,
    dc_timezone: str,
    blast_radius_count: int | None = None,
) -> SlotEvaluationResult:
    """Evaluate a candidate slot with 100% parity against core-backend conflict-evaluator.ts."""
    target_set = set(target_asset_refs)
    sorted_targets = sorted(target_set)
    hard_blocks: list[GuardrailFindingV1] = []
    soft_warnings: list[GuardrailFindingV1] = []

    # 1. HARD_BLOCK: Change Freeze overlap
    for freeze in active_freezes:
        f_start = parse_utc(freeze.starts_at_utc)
        f_end = parse_utc(freeze.ends_at_utc)
        if not _intervals_overlap(starts_at_utc, ends_at_utc, f_start, f_end):
            continue
        affected = sorted(ref for ref in freeze.resolved_asset_refs if ref in target_set)
        if affected:
            hard_blocks.append(
                GuardrailFindingV1(
                    code=GuardrailFindingCode.CHANGE_FREEZE_OVERLAP,
                    severity=GuardrailSeverity.HARD_BLOCK,
                    message=f"Overlaps active Change Freeze {freeze.freeze_id}",
                    downstream_asset_ref=None,
                    conflicting_ids=[freeze.freeze_id],
                    affected_asset_refs=affected,
                )
            )

    overlapping_windows = [
        w
        for w in existing_windows
        if w.status in {WindowStatusFilter.SCHEDULED, WindowStatusFilter.ACTIVE}
        and _intervals_overlap(
            starts_at_utc,
            ends_at_utc,
            parse_utc(w.starts_at_utc),
            parse_utc(w.ends_at_utc),
        )
    ]

    # 2. HARD_BLOCK: N+1 Redundancy loss (powered_by / cooled_by)
    node_by_ref = {n.ref: n for n in graph_snapshot.nodes}
    supply_parents: dict[str, dict[GraphEdgeKind, set[str]]] = defaultdict(
        lambda: {GraphEdgeKind.POWERED_BY: set(), GraphEdgeKind.COOLED_BY: set()}
    )
    downstream_by_supply: dict[str, dict[GraphEdgeKind, set[str]]] = defaultdict(
        lambda: {GraphEdgeKind.POWERED_BY: set(), GraphEdgeKind.COOLED_BY: set()}
    )
    for edge in graph_snapshot.edges:
        if edge.kind in {GraphEdgeKind.POWERED_BY, GraphEdgeKind.COOLED_BY}:
            supply_parents[edge.src_ref][edge.kind].add(edge.dst_ref)
            downstream_by_supply[edge.dst_ref][edge.kind].add(edge.src_ref)

    seen_n_plus_1: set[str] = set()
    for target_ref in sorted_targets:
        downstreams = downstream_by_supply.get(target_ref)
        if not downstreams:
            continue
        for kind in (GraphEdgeKind.POWERED_BY, GraphEdgeKind.COOLED_BY):
            for downstream_ref in sorted(downstreams[kind]):
                dedupe_key = f"{downstream_ref}:{kind.value}"
                if dedupe_key in seen_n_plus_1:
                    continue
                parents = supply_parents[downstream_ref][kind]
                if len(parents) < 2:
                    continue
                sibling_parents = sorted(p for p in parents if p != target_ref)
                conflicting_win_ids: set[str] = set()
                all_siblings_unavailable = True

                for sibling in sibling_parents:
                    if sibling in target_set:
                        continue
                    sib_node = node_by_ref.get(sibling)
                    if sib_node and (sib_node.status or "").upper() == "MAINTENANCE":
                        continue
                    covering = [
                        w.window_id
                        for w in overlapping_windows
                        if sibling in w.resolved_asset_refs
                    ]
                    if covering:
                        conflicting_win_ids.update(covering)
                        continue
                    all_siblings_unavailable = False
                    break

                if all_siblings_unavailable:
                    seen_n_plus_1.add(dedupe_key)
                    hard_blocks.append(
                        GuardrailFindingV1(
                            code=GuardrailFindingCode.REDUNDANCY_N_PLUS_1_LOSS,
                            severity=GuardrailSeverity.HARD_BLOCK,
                            message=(
                                f"Loss of N+1 {kind.value} redundancy for downstream {downstream_ref}"
                            ),
                            downstream_asset_ref=downstream_ref,
                            conflicting_ids=sorted(conflicting_win_ids),
                            affected_asset_refs=sorted([target_ref, *sibling_parents]),
                        )
                    )

    # 3. SOFT_WARNING: Direct scope overlap
    for win in overlapping_windows:
        overlap_refs = sorted(r for r in win.resolved_asset_refs if r in target_set)
        if overlap_refs:
            soft_warnings.append(
                GuardrailFindingV1(
                    code=GuardrailFindingCode.DIRECT_SCOPE_OVERLAP,
                    severity=GuardrailSeverity.SOFT_WARNING,
                    message=f"Overlaps existing MaintenanceWindow {win.window_id}",
                    downstream_asset_ref=None,
                    conflicting_ids=[win.window_id],
                    affected_asset_refs=overlap_refs,
                )
            )

    # 4. SOFT_WARNING: Blast radius overlap via runs_on / depends_on
    related_workloads: set[str] = set()
    for edge in graph_snapshot.edges:
        if edge.kind not in {GraphEdgeKind.RUNS_ON, GraphEdgeKind.DEPENDS_ON}:
            continue
        if edge.dst_ref in target_set:
            related_workloads.add(edge.src_ref)
        if edge.src_ref in target_set:
            related_workloads.add(edge.dst_ref)
    if related_workloads:
        for win in overlapping_windows:
            shared = sorted(r for r in win.resolved_asset_refs if r in related_workloads)
            if shared:
                soft_warnings.append(
                    GuardrailFindingV1(
                        code=GuardrailFindingCode.BLAST_RADIUS_OVERLAP,
                        severity=GuardrailSeverity.SOFT_WARNING,
                        message=f"Shares dependency blast radius with window {win.window_id}",
                        downstream_asset_ref=None,
                        conflicting_ids=[win.window_id],
                        affected_asset_refs=shared,
                    )
                )

    # 5. SOFT_WARNING: Rack concurrency exceeded
    rack_parents: dict[str, str] = {}
    for edge in graph_snapshot.edges:
        if edge.kind == GraphEdgeKind.CONTAINS and edge.src_ref.startswith("rack:"):
            rack_parents[edge.dst_ref] = edge.src_ref
    target_racks = sorted({rack_parents[ref] for ref in target_set if ref in rack_parents})
    for rack_ref in target_racks:
        concurrent_ids = [
            win.window_id
            for win in overlapping_windows
            if any(rack_parents.get(r) == rack_ref for r in win.resolved_asset_refs)
        ]
        if len(concurrent_ids) + 1 > policy.max_concurrent_windows_per_rack:
            soft_warnings.append(
                GuardrailFindingV1(
                    code=GuardrailFindingCode.RACK_CONCURRENCY_EXCEEDED,
                    severity=GuardrailSeverity.SOFT_WARNING,
                    message=(
                        f"Exceeds max_concurrent_windows_per_rack "
                        f"({policy.max_concurrent_windows_per_rack}) on {rack_ref}"
                    ),
                    downstream_asset_ref=None,
                    conflicting_ids=sorted(concurrent_ids),
                    affected_asset_refs=[rack_ref],
                )
            )

    # 6. SOFT_WARNING: Outside preferred hours
    within_pref = is_within_preferred_hours(
        starts_at_utc,
        ends_at_utc,
        policy.preferred_hours,
        dc_timezone,
    )
    if policy.preferred_hours and not within_pref:
        soft_warnings.append(
            GuardrailFindingV1(
                code=GuardrailFindingCode.OUTSIDE_PREFERRED_HOURS,
                severity=GuardrailSeverity.SOFT_WARNING,
                message=f"Outside DC preferred maintenance hours ({dc_timezone})",
                downstream_asset_ref=None,
                conflicting_ids=[],
                affected_asset_refs=sorted_targets,
            )
        )

    blast = (
        blast_radius_count
        if blast_radius_count is not None
        else compute_blast_radius_count(sorted_targets, graph_snapshot)
    )
    return SlotEvaluationResult(
        starts_at_utc=starts_at_utc,
        ends_at_utc=ends_at_utc,
        hard_blocks=tuple(hard_blocks),
        soft_warnings=tuple(soft_warnings),
        blast_radius_count=blast,
        within_preferred_hours=within_pref,
    )


def score_slot(
    ctx: SlotScoreContext,
    *,
    weights: ScoringWeights,
    extra_scorers: Sequence[SlotScorerFn] = (),
) -> float:
    """Compute deterministic slot score with URGENT earliness bonus and extension hooks."""
    score = (
        weights.base_score
        - weights.soft_warning_penalty * len(ctx.soft_warnings)
        - weights.blast_radius_penalty * ctx.blast_radius_count
        + weights.batch_consolidation_bonus * len(ctx.batch_consolidated_ids)
        + (weights.preferred_hour_bonus if ctx.within_preferred_hours else 0.0)
    )
    if ctx.urgency == ProposalUrgency.URGENT:
        total_span = max(1.0, (ctx.search_to_utc - ctx.search_from_utc).total_seconds())
        delay = max(0.0, (ctx.starts_at_utc - ctx.search_from_utc).total_seconds())
        earliness_ratio = max(0.0, min(1.0, 1.0 - (delay / total_span)))
        score += weights.urgent_earliness_max_bonus * earliness_ratio

    for scorer in extra_scorers:
        score += float(scorer(ctx))
    return round(score, 2)


def solve_schedule(
    *,
    target_asset_refs: Sequence[str],
    duration_minutes: int,
    search_from_utc: datetime,
    search_to_utc: datetime,
    urgency: ProposalUrgency,
    policy: SchedulingDispatchPolicyV1,
    graph_snapshot: SchedulingDispatchGraphSnapshotV1,
    active_freezes: Sequence[SchedulingDispatchFreezeV1],
    existing_windows: Sequence[SchedulingDispatchWindowV1],
    dc_timezone: str = "Asia/Ho_Chi_Minh",
    batch_consolidated_ids: Sequence[str] = (),
    weights: ScoringWeights | None = None,
    extra_scorers: Sequence[SlotScorerFn] = (),
    extra_hard_guardrails: Sequence[HardGuardrailFn] = (),
    step_minutes: int = DEFAULT_STEP_MINUTES,
    min_spacing_minutes: int = DEFAULT_MIN_SLOT_SPACING_MINUTES,
) -> SolverOutput:
    """Scan [search_from_utc, search_to_utc] at 15-min steps and return Top-3 safe slots or abstain."""
    active_weights = weights or ScoringWeights()
    duration = timedelta(minutes=duration_minutes)
    if search_to_utc - search_from_utc < duration:
        return SolverOutput(
            abstained=True,
            candidate_slots=[],
            abstain_reason=(
                f"Search window ({format_utc(search_from_utc)} .. {format_utc(search_to_utc)}) "
                f"is shorter than requested duration ({duration_minutes}m)."
            ),
        )

    sorted_targets = tuple(sorted(set(target_asset_refs)))
    blast_count = compute_blast_radius_count(sorted_targets, graph_snapshot)
    batch_tuple = tuple(sorted(set(batch_consolidated_ids)))
    step = timedelta(minutes=max(1, step_minutes))

    scored_candidates: list[tuple[float, SlotEvaluationResult]] = []
    blocking_ids_by_code: dict[str, set[str]] = defaultdict(set)
    cursor = search_from_utc
    steps_run = 0

    while cursor + duration <= search_to_utc and steps_run < MAX_SCAN_STEPS:
        steps_run += 1
        slot_end = cursor + duration
        eval_res = evaluate_slot(
            starts_at_utc=cursor,
            ends_at_utc=slot_end,
            target_asset_refs=sorted_targets,
            graph_snapshot=graph_snapshot,
            active_freezes=active_freezes,
            existing_windows=existing_windows,
            policy=policy,
            dc_timezone=dc_timezone,
            blast_radius_count=blast_count,
        )

        ctx = SlotScoreContext(
            starts_at_utc=cursor,
            ends_at_utc=slot_end,
            search_from_utc=search_from_utc,
            search_to_utc=search_to_utc,
            urgency=urgency,
            soft_warnings=eval_res.soft_warnings,
            blast_radius_count=eval_res.blast_radius_count,
            batch_consolidated_ids=batch_tuple,
            within_preferred_hours=eval_res.within_preferred_hours,
            target_asset_refs=sorted_targets,
        )
        extra_blocks: list[GuardrailFindingV1] = []
        for guardrail_fn in extra_hard_guardrails:
            extra_blocks.extend(guardrail_fn(ctx))

        all_blocks = [*eval_res.hard_blocks, *extra_blocks]
        if all_blocks:
            for blk in all_blocks:
                for cid in blk.conflicting_ids:
                    blocking_ids_by_code[blk.code.value].add(cid)
                if not blk.conflicting_ids and blk.downstream_asset_ref:
                    blocking_ids_by_code[blk.code.value].add(blk.downstream_asset_ref)
                elif not blk.conflicting_ids:
                    blocking_ids_by_code[blk.code.value].add("POLICY_OR_MAINTENANCE")
        else:
            slot_score = score_slot(
                ctx,
                weights=active_weights,
                extra_scorers=extra_scorers,
            )
            scored_candidates.append((slot_score, eval_res))

        cursor += step

    blocking_summary = {k: sorted(v) for k, v in sorted(blocking_ids_by_code.items())}
    if not scored_candidates:
        reasons = [
            f"{code}: {', '.join(ids)}" if ids else code
            for code, ids in blocking_summary.items()
        ]
        detail = "; ".join(reasons) if reasons else "No non-blocked interval found"
        return SolverOutput(
            abstained=True,
            candidate_slots=[],
            abstain_reason=(
                f"All {steps_run} candidate intervals in search range were blocked by hard guardrails ({detail})."
            ),
            blocking_summary=blocking_summary,
            evaluated_slot_count=steps_run,
        )

    scored_candidates.sort(key=lambda item: (-item[0], item[1].starts_at_utc))

    min_spacing = timedelta(minutes=min_spacing_minutes)
    picked: list[tuple[float, SlotEvaluationResult]] = []
    for cand_score, cand_eval in scored_candidates:
        if all(
            abs(cand_eval.starts_at_utc - existing_eval.starts_at_utc) >= min_spacing
            for _, existing_eval in picked
        ):
            picked.append((cand_score, cand_eval))
            if len(picked) == 3:
                break

    candidate_slots = [
        CandidateSlotV1(
            slot_index=idx,
            starts_at_utc=format_utc(ev.starts_at_utc),
            ends_at_utc=format_utc(ev.ends_at_utc),
            score=sc,
            blast_radius_count=ev.blast_radius_count,
            soft_warnings=list(ev.soft_warnings),
            batch_consolidated_ids=list(batch_tuple),
        )
        for idx, (sc, ev) in enumerate(picked)
    ]

    return SolverOutput(
        abstained=False,
        candidate_slots=candidate_slots,
        abstain_reason=None,
        blocking_summary=blocking_summary,
        evaluated_slot_count=steps_run,
    )
