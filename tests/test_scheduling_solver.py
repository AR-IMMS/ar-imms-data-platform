"""Offline acceptance-gate & scenario tests for deterministic Scheduling Solver and Consolidator."""

from __future__ import annotations

from datetime import datetime, timezone

from ai_runtime.scheduling.consolidator import ConsolidationConfig, consolidate_scan_batches
from ai_runtime.scheduling.solver import (
    SlotScoreContext,
    is_within_preferred_hours,
    parse_utc,
    solve_schedule,
)
from contracts.v1.scheduling import (
    AlertSeverity,
    GraphEdgeKind,
    GuardrailFindingCode,
    PreferredHourWindowV1,
    ProposalUrgency,
    SchedulingDispatchFreezeV1,
    SchedulingDispatchGraphEdgeV1,
    SchedulingDispatchGraphNodeV1,
    SchedulingDispatchGraphSnapshotV1,
    SchedulingDispatchPolicyV1,
    SchedulingDispatchWindowV1,
    SchedulingScanRecurringAlertV1,
    SchedulingScanRequestV1,
    SchedulingScanUpcomingOccurrenceV1,
    WindowStatusFilter,
)


def _node(ref: str, kind: str = "asset", status: str = "ACTIVE", asset_type: str | None = "NODE"):
    return SchedulingDispatchGraphNodeV1(
        ref=ref,
        kind=kind,
        name=ref,
        status=status,
        asset_type=asset_type,
    )


def _edge(src: str, dst: str, kind: GraphEdgeKind):
    return SchedulingDispatchGraphEdgeV1(src_ref=src, dst_ref=dst, kind=kind)


def _base_graph() -> SchedulingDispatchGraphSnapshotV1:
    return SchedulingDispatchGraphSnapshotV1(
        graph_version="agv-test-1",
        nodes=[
            _node("rack:rack-01", kind="rack", asset_type=None),
            _node("asset:pdu-a", asset_type="PDU"),
            _node("asset:pdu-b", asset_type="PDU"),
            _node("asset:crac-1", asset_type="CRAC"),
            _node("asset:crac-2", asset_type="CRAC"),
            _node("asset:node-01", asset_type="NODE"),
            _node("asset:node-02", asset_type="NODE"),
            _node("workload:api-gw", kind="workload", asset_type=None),
        ],
        edges=[
            _edge("rack:rack-01", "asset:node-01", GraphEdgeKind.CONTAINS),
            _edge("rack:rack-01", "asset:node-02", GraphEdgeKind.CONTAINS),
            _edge("asset:node-01", "asset:pdu-a", GraphEdgeKind.POWERED_BY),
            _edge("asset:node-01", "asset:pdu-b", GraphEdgeKind.POWERED_BY),
            _edge("asset:node-01", "asset:crac-1", GraphEdgeKind.COOLED_BY),
            _edge("asset:node-01", "asset:crac-2", GraphEdgeKind.COOLED_BY),
            _edge("workload:api-gw", "asset:node-01", GraphEdgeKind.RUNS_ON),
        ],
    )


def test_zero_hard_block_violations_for_change_freeze_and_n_plus_1_redundancy():
    graph = _base_graph()
    policy = SchedulingDispatchPolicyV1(preferred_hours=[], max_concurrent_windows_per_rack=2)
    # Freeze blocks 00:00..02:00 UTC; PDU-A window blocks 02:00..04:00 UTC -> PDU-B must avoid 00:00..04:00
    freezes = [
        SchedulingDispatchFreezeV1(
            freeze_id="frz-1",
            resolved_asset_refs=["asset:pdu-b"],
            starts_at_utc="2026-12-28T00:00:00Z",
            ends_at_utc="2026-12-28T02:00:00Z",
        )
    ]
    windows = [
        SchedulingDispatchWindowV1(
            window_id="win-pdu-a",
            resolved_asset_refs=["asset:pdu-a"],
            starts_at_utc="2026-12-28T02:00:00Z",
            ends_at_utc="2026-12-28T04:00:00Z",
            status=WindowStatusFilter.ACTIVE,
        )
    ]

    out = solve_schedule(
        target_asset_refs=["asset:pdu-b"],
        duration_minutes=60,
        search_from_utc=parse_utc("2026-12-28T00:00:00Z"),
        search_to_utc=parse_utc("2026-12-28T08:00:00Z"),
        urgency=ProposalUrgency.URGENT,
        policy=policy,
        graph_snapshot=graph,
        active_freezes=freezes,
        existing_windows=windows,
        dc_timezone="Asia/Ho_Chi_Minh",
    )

    assert out.abstained is False
    assert len(out.candidate_slots) == 3
    for slot in out.candidate_slots:
        assert parse_utc(slot.starts_at_utc) >= parse_utc("2026-12-28T04:00:00Z")


def test_abstain_100_percent_when_entire_range_blocked_by_freeze_or_n_plus_1_maintenance():
    graph = _base_graph()
    # Case 1: Full Change Freeze
    freezes = [
        SchedulingDispatchFreezeV1(
            freeze_id="frz-full",
            resolved_asset_refs=["asset:node-01"],
            starts_at_utc="2026-12-28T00:00:00Z",
            ends_at_utc="2026-12-28T12:00:00Z",
        )
    ]
    out_freeze = solve_schedule(
        target_asset_refs=["asset:node-01"],
        duration_minutes=60,
        search_from_utc=parse_utc("2026-12-28T00:00:00Z"),
        search_to_utc=parse_utc("2026-12-28T12:00:00Z"),
        urgency=ProposalUrgency.ROUTINE,
        policy=SchedulingDispatchPolicyV1(),
        graph_snapshot=graph,
        active_freezes=freezes,
        existing_windows=[],
    )
    assert out_freeze.abstained is True
    assert out_freeze.candidate_slots == []
    assert out_freeze.abstain_reason and "frz-full" in out_freeze.abstain_reason

    # Case 2: Sibling CRAC-1 already in MAINTENANCE -> CRAC-2 cannot be scheduled
    maint_nodes = [
        _node("asset:crac-1", status="MAINTENANCE", asset_type="CRAC")
        if n.ref == "asset:crac-1"
        else n
        for n in graph.nodes
    ]
    graph_maint = SchedulingDispatchGraphSnapshotV1(
        graph_version=graph.graph_version,
        nodes=maint_nodes,
        edges=graph.edges,
    )
    out_n1 = solve_schedule(
        target_asset_refs=["asset:crac-2"],
        duration_minutes=30,
        search_from_utc=parse_utc("2026-12-28T00:00:00Z"),
        search_to_utc=parse_utc("2026-12-28T04:00:00Z"),
        urgency=ProposalUrgency.URGENT,
        policy=SchedulingDispatchPolicyV1(),
        graph_snapshot=graph_maint,
        active_freezes=[],
        existing_windows=[],
    )
    assert out_n1.abstained is True
    assert GuardrailFindingCode.REDUNDANCY_N_PLUS_1_LOSS.value in out_n1.blocking_summary


def test_preferred_hours_utc_plus_7_sunday_midnight_boundary_parity():
    # Sunday (day_of_week=0 in JS/core-backend) 02:00-05:00 Asia/Ho_Chi_Minh
    # == Saturday 2026-12-26 19:00-22:00 UTC!
    preferred = [PreferredHourWindowV1(day_of_week=0, start_hhmm="02:00", end_hhmm="05:00")]
    assert is_within_preferred_hours(
        parse_utc("2026-12-26T19:00:00Z"),
        parse_utc("2026-12-26T20:00:00Z"),
        preferred,
        "Asia/Ho_Chi_Minh",
    )
    # Monday 02:00 UTC+7 (Sunday 19:00 UTC) must NOT match Sunday-only rule
    assert not is_within_preferred_hours(
        parse_utc("2026-12-27T19:00:00Z"),
        parse_utc("2026-12-27T20:00:00Z"),
        preferred,
        "Asia/Ho_Chi_Minh",
    )


def test_synthetic_dc_scenarios_top1_accuracy_and_extensible_scorer():
    graph = _base_graph()
    # Preferred hours: Monday 02:00-05:00 UTC+7 == Sunday 2026-12-27 19:00-22:00 UTC
    policy = SchedulingDispatchPolicyV1(
        preferred_hours=[PreferredHourWindowV1(day_of_week=1, start_hhmm="02:00", end_hhmm="05:00")],
        max_concurrent_windows_per_rack=1,
    )

    scenarios_passed = 0
    total_scenarios = 10

    # Scenario 1: ROUTINE selects preferred window over earlier off-hours
    s1 = solve_schedule(
        target_asset_refs=["asset:node-02"],
        duration_minutes=60,
        search_from_utc=parse_utc("2026-12-27T17:00:00Z"),
        search_to_utc=parse_utc("2026-12-27T22:00:00Z"),
        urgency=ProposalUrgency.ROUTINE,
        policy=policy,
        graph_snapshot=graph,
        active_freezes=[],
        existing_windows=[],
    )
    if s1.candidate_slots[0].starts_at_utc == "2026-12-27T19:00:00Z":
        scenarios_passed += 1

    # Scenario 2: URGENT selects earliest safe slot despite outside preferred hours (100 - 20 + 30 = 110 vs 100 + 25 = 125? Wait: let's check!)
    # With no preferred_hours configured (or when preferred hour is much later), URGENT picks earliest
    s2 = solve_schedule(
        target_asset_refs=["asset:node-02"],
        duration_minutes=60,
        search_from_utc=parse_utc("2026-12-27T10:00:00Z"),
        search_to_utc=parse_utc("2026-12-28T10:00:00Z"),
        urgency=ProposalUrgency.URGENT,
        policy=SchedulingDispatchPolicyV1(preferred_hours=[], max_concurrent_windows_per_rack=2),
        graph_snapshot=graph,
        active_freezes=[],
        existing_windows=[],
    )
    if s2.candidate_slots[0].starts_at_utc == "2026-12-27T10:00:00Z":
        scenarios_passed += 1

    # Scenario 3: Avoid RACK_CONCURRENCY_EXCEEDED on node-01 when node-02 has window 19:00..20:00
    s3 = solve_schedule(
        target_asset_refs=["asset:node-01"],
        duration_minutes=60,
        search_from_utc=parse_utc("2026-12-27T19:00:00Z"),
        search_to_utc=parse_utc("2026-12-27T22:00:00Z"),
        urgency=ProposalUrgency.ROUTINE,
        policy=policy,
        graph_snapshot=graph,
        active_freezes=[],
        existing_windows=[
            SchedulingDispatchWindowV1(
                window_id="win-n2",
                resolved_asset_refs=["asset:node-02"],
                starts_at_utc="2026-12-27T19:00:00Z",
                ends_at_utc="2026-12-27T20:00:00Z",
                status=WindowStatusFilter.SCHEDULED,
            )
        ],
    )
    if s3.candidate_slots[0].starts_at_utc == "2026-12-27T20:00:00Z":
        scenarios_passed += 1

    # Scenario 4: Avoid BLAST_RADIUS_OVERLAP (workload:api-gw window 19:00..20:00)
    s4 = solve_schedule(
        target_asset_refs=["asset:node-01"],
        duration_minutes=60,
        search_from_utc=parse_utc("2026-12-27T19:00:00Z"),
        search_to_utc=parse_utc("2026-12-27T22:00:00Z"),
        urgency=ProposalUrgency.ROUTINE,
        policy=SchedulingDispatchPolicyV1(preferred_hours=policy.preferred_hours, max_concurrent_windows_per_rack=3),
        graph_snapshot=graph,
        active_freezes=[],
        existing_windows=[
            SchedulingDispatchWindowV1(
                window_id="win-wl",
                resolved_asset_refs=["workload:api-gw"],
                starts_at_utc="2026-12-27T19:00:00Z",
                ends_at_utc="2026-12-27T20:00:00Z",
                status=WindowStatusFilter.SCHEDULED,
            )
        ],
    )
    if s4.candidate_slots[0].starts_at_utc == "2026-12-27T20:00:00Z":
        scenarios_passed += 1

    # Scenario 5: Top-3 diversity >= 30 minutes spacing
    if all(
        abs(
            (
                parse_utc(s2.candidate_slots[i].starts_at_utc)
                - parse_utc(s2.candidate_slots[j].starts_at_utc)
            ).total_seconds()
        )
        >= 1800
        for i in range(len(s2.candidate_slots))
        for j in range(i + 1, len(s2.candidate_slots))
    ):
        scenarios_passed += 1

    # Scenario 6: Blast radius count includes workload:api-gw for node-01
    if s4.candidate_slots[0].blast_radius_count == 1:
        scenarios_passed += 1

    # Scenario 7: Batch consolidation bonus increases score
    s7 = solve_schedule(
        target_asset_refs=["asset:node-02"],
        duration_minutes=60,
        search_from_utc=parse_utc("2026-12-27T19:00:00Z"),
        search_to_utc=parse_utc("2026-12-27T21:00:00Z"),
        urgency=ProposalUrgency.ROUTINE,
        policy=policy,
        graph_snapshot=graph,
        active_freezes=[],
        existing_windows=[],
        batch_consolidated_ids=["alt-1", "pmo-1"],
    )
    if s7.candidate_slots[0].score == 155.0:
        scenarios_passed += 1

    # Scenario 8: Custom extra_scorers hook shifts ranking without modifying solver
    def prefer_21_utc(ctx: SlotScoreContext) -> float:
        return 50.0 if ctx.starts_at_utc.hour == 21 else 0.0

    s8 = solve_schedule(
        target_asset_refs=["asset:node-02"],
        duration_minutes=60,
        search_from_utc=parse_utc("2026-12-27T19:00:00Z"),
        search_to_utc=parse_utc("2026-12-27T22:00:00Z"),
        urgency=ProposalUrgency.ROUTINE,
        policy=policy,
        graph_snapshot=graph,
        active_freezes=[],
        existing_windows=[],
        extra_scorers=[prefer_21_utc],
    )
    if s8.candidate_slots[0].starts_at_utc == "2026-12-27T21:00:00Z":
        scenarios_passed += 1

    # Scenario 9: Short search range (< duration) abstains cleanly
    s9 = solve_schedule(
        target_asset_refs=["asset:node-02"],
        duration_minutes=120,
        search_from_utc=parse_utc("2026-12-27T19:00:00Z"),
        search_to_utc=parse_utc("2026-12-27T20:00:00Z"),
        urgency=ProposalUrgency.ROUTINE,
        policy=policy,
        graph_snapshot=graph,
        active_freezes=[],
        existing_windows=[],
    )
    if s9.abstained is True:
        scenarios_passed += 1

    # Scenario 10: Direct scope overlap emits SOFT_WARNING (not hard block)
    s10 = solve_schedule(
        target_asset_refs=["asset:node-02"],
        duration_minutes=60,
        search_from_utc=parse_utc("2026-12-27T19:00:00Z"),
        search_to_utc=parse_utc("2026-12-27T20:00:00Z"),
        urgency=ProposalUrgency.ROUTINE,
        policy=SchedulingDispatchPolicyV1(preferred_hours=[], max_concurrent_windows_per_rack=3),
        graph_snapshot=graph,
        active_freezes=[],
        existing_windows=[
            SchedulingDispatchWindowV1(
                window_id="win-overlap",
                resolved_asset_refs=["asset:node-02"],
                starts_at_utc="2026-12-27T19:00:00Z",
                ends_at_utc="2026-12-27T20:00:00Z",
                status=WindowStatusFilter.ACTIVE,
            )
        ],
    )
    if (
        not s10.abstained
        and any(w.code == GuardrailFindingCode.DIRECT_SCOPE_OVERLAP for w in s10.candidate_slots[0].soft_warnings)
    ):
        scenarios_passed += 1

    assert scenarios_passed / total_scenarios >= 0.9


def test_proactive_scan_consolidator_groups_by_rack_and_caps_proposals():
    graph = _base_graph()
    req = SchedulingScanRequestV1(
        event_time_utc="2026-12-27T10:00:00Z",
        request_id="req-scan-1",
        scan_id="scan-123",
        lookback_days=14,
        horizon_days=7,
        search_from_utc="2026-12-27T10:00:00Z",
        search_to_utc="2026-12-28T10:00:00Z",
        policy=SchedulingDispatchPolicyV1(),
        graph_snapshot=graph,
        recurring_alerts=[
            SchedulingScanRecurringAlertV1(
                alert_id="alt-1",
                asset_ref="asset:node-01",
                rack_id="rack-01",
                rule_uid="high_cpu",
                severity=AlertSeverity.HIGH,
                occurrence_count=3,
                last_seen_at_utc="2026-12-27T09:50:00Z",
            ),
            SchedulingScanRecurringAlertV1(
                alert_id="alt-2",
                asset_ref="asset:node-02",
                rack_id=None,
                rule_uid="fan_warn",
                severity=AlertSeverity.MEDIUM,
                occurrence_count=2,
                last_seen_at_utc="2026-12-27T09:55:00Z",
            ),
            SchedulingScanRecurringAlertV1(
                alert_id="alt-noise",
                asset_ref="asset:pdu-a",
                rack_id=None,
                rule_uid="minor_spike",
                severity=AlertSeverity.LOW,
                occurrence_count=1,
                last_seen_at_utc="2026-12-27T09:00:00Z",
            ),
        ],
        upcoming_occurrences=[
            SchedulingScanUpcomingOccurrenceV1(
                occurrence_id="pmo-1",
                schedule_id="pms-1",
                title="Rack 01 Check",
                resolved_asset_refs=["asset:node-01"],
                scheduled_start_at_utc="2026-12-28T02:00:00Z",
                scheduled_end_at_utc="2026-12-28T03:30:00Z",
                status="SCHEDULED",
            )
        ],
    )

    batches = consolidate_scan_batches(req, config=ConsolidationConfig(max_proposals=5))
    assert len(batches) == 1
    batch = batches[0]
    assert batch.group_key == "rack:rack-01"
    assert batch.proposal_id.startswith("prp-scan-")
    assert batch.target_asset_refs == ["asset:node-01", "asset:node-02"]
    assert batch.batch_consolidated_ids == ["alt-1", "alt-2", "pmo-1"]
    assert batch.duration_minutes == 90
    assert batch.urgency == ProposalUrgency.ROUTINE
