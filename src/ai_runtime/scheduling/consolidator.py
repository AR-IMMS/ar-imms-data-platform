"""Proactive Scan batch consolidator grouping recurring alerts and upcoming PMs by rack/room."""

from __future__ import annotations

import hashlib
from collections import defaultdict
from dataclasses import dataclass

from ai_runtime.scheduling.solver import parse_utc
from contracts.v1.scheduling import (
    AlertSeverity,
    GraphEdgeKind,
    ProposalUrgency,
    SchedulingDispatchGraphSnapshotV1,
    SchedulingScanRequestV1,
)

_SEVERITY_RANK: dict[AlertSeverity, int] = {
    AlertSeverity.CRITICAL: 4,
    AlertSeverity.HIGH: 3,
    AlertSeverity.MEDIUM: 2,
    AlertSeverity.LOW: 1,
}


@dataclass(frozen=True, slots=True)
class ConsolidationConfig:
    """Configurable thresholds for Proactive Scan batching."""

    min_alert_occurrences: int = 2
    max_proposals: int = 5
    default_duration_minutes: int = 60
    min_duration_minutes: int = 30
    max_duration_minutes: int = 240


@dataclass(frozen=True, slots=True)
class ConsolidationBatch:
    group_key: str
    proposal_id: str
    target_asset_refs: list[str]
    batch_consolidated_ids: list[str]
    duration_minutes: int
    urgency: ProposalUrgency
    priority_rank: tuple[int, int]
    summary_context: str


def _deterministic_proposal_id(scan_id: str, group_key: str) -> str:
    digest = hashlib.sha256(f"{scan_id}:{group_key}".encode("utf-8")).hexdigest()[:12]
    return f"prp-scan-{digest}"


def _build_topology_maps(
    snapshot: SchedulingDispatchGraphSnapshotV1,
) -> tuple[dict[str, str], dict[str, set[str]]]:
    """Return (child_to_parent, container_to_assets) using `contains` edges."""
    parent_of: dict[str, str] = {}
    children_of: dict[str, list[str]] = defaultdict(list)
    for edge in snapshot.edges:
        if edge.kind == GraphEdgeKind.CONTAINS:
            parent_of[edge.dst_ref] = edge.src_ref
            children_of[edge.src_ref].append(edge.dst_ref)

    assets_under: dict[str, set[str]] = defaultdict(set)
    for container_ref in list(children_of.keys()):
        stack = list(children_of[container_ref])
        seen: set[str] = set()
        while stack:
            cur = stack.pop()
            if cur in seen:
                continue
            seen.add(cur)
            if cur.startswith("asset:"):
                assets_under[container_ref].add(cur)
            stack.extend(children_of.get(cur, ()))

    return parent_of, assets_under


def _resolve_rack_or_room_key(
    *,
    asset_ref: str | None,
    rack_id: str | None,
    room_id: str | None,
    parent_of: dict[str, str],
) -> str | None:
    if rack_id:
        return rack_id if rack_id.startswith("rack:") else f"rack:{rack_id}"
    if asset_ref:
        cur = parent_of.get(asset_ref)
        while cur:
            if cur.startswith("rack:"):
                return cur
            if cur.startswith("room:") and not room_id:
                room_id = cur
            cur = parent_of.get(cur)
    if room_id:
        return room_id if room_id.startswith("room:") else f"room:{room_id}"
    return asset_ref


def consolidate_scan_batches(
    req: SchedulingScanRequestV1,
    *,
    config: ConsolidationConfig | None = None,
) -> list[ConsolidationBatch]:
    """Group qualifying recurring alerts and upcoming PM occurrences by rack/room."""
    cfg = config or ConsolidationConfig()
    parent_of, assets_under = _build_topology_maps(req.graph_snapshot)

    @dataclass
    class _Bucket:
        asset_refs: set[str]
        consolidated_ids: list[str]
        alert_count: int = 0
        pm_count: int = 0
        max_severity: int = 0
        max_duration_min: int = 0
        rules: list[str] = None  # type: ignore[assignment]

        def __post_init__(self) -> None:
            if self.rules is None:
                self.rules = []

    buckets: dict[str, _Bucket] = {}

    for alert in req.recurring_alerts:
        qualifies = alert.occurrence_count >= cfg.min_alert_occurrences or alert.severity in {
            AlertSeverity.CRITICAL,
            AlertSeverity.HIGH,
        }
        if not qualifies:
            continue

        group_key = _resolve_rack_or_room_key(
            asset_ref=alert.asset_ref,
            rack_id=alert.rack_id,
            room_id=alert.room_id,
            parent_of=parent_of,
        )
        if not group_key:
            continue

        resolved_assets: set[str] = set()
        if alert.asset_ref:
            resolved_assets.add(alert.asset_ref)
        elif group_key in assets_under:
            resolved_assets.update(assets_under[group_key])

        if not resolved_assets:
            continue

        bucket = buckets.setdefault(
            group_key,
            _Bucket(asset_refs=set(), consolidated_ids=[]),
        )
        bucket.asset_refs.update(resolved_assets)
        if alert.alert_id not in bucket.consolidated_ids:
            bucket.consolidated_ids.append(alert.alert_id)
        bucket.alert_count += 1
        bucket.max_severity = max(bucket.max_severity, _SEVERITY_RANK[alert.severity])
        if alert.rule_uid not in bucket.rules:
            bucket.rules.append(alert.rule_uid)

    for occ in req.upcoming_occurrences:
        if not occ.resolved_asset_refs:
            continue
        first_asset = occ.resolved_asset_refs[0]
        group_key = _resolve_rack_or_room_key(
            asset_ref=first_asset,
            rack_id=None,
            room_id=None,
            parent_of=parent_of,
        )
        if not group_key or group_key not in buckets:
            continue

        bucket = buckets[group_key]
        bucket.asset_refs.update(occ.resolved_asset_refs)
        if occ.occurrence_id not in bucket.consolidated_ids:
            bucket.consolidated_ids.append(occ.occurrence_id)
        bucket.pm_count += 1
        dur_min = int(
            (parse_utc(occ.scheduled_end_at_utc) - parse_utc(occ.scheduled_start_at_utc)).total_seconds()
            // 60
        )
        bucket.max_duration_min = max(bucket.max_duration_min, dur_min)

    batches: list[ConsolidationBatch] = []
    for group_key, bucket in buckets.items():
        if bucket.alert_count == 0 or not bucket.asset_refs:
            continue
        duration = bucket.max_duration_min or cfg.default_duration_minutes
        duration = max(cfg.min_duration_minutes, min(cfg.max_duration_minutes, duration))
        urgency = (
            ProposalUrgency.URGENT
            if bucket.max_severity >= _SEVERITY_RANK[AlertSeverity.CRITICAL]
            else ProposalUrgency.ROUTINE
        )
        summary = (
            f"Group {group_key}: {bucket.alert_count} recurring alert(s) "
            f"[{', '.join(bucket.rules[:3])}] + {bucket.pm_count} upcoming PM(s)"
        )
        batches.append(
            ConsolidationBatch(
                group_key=group_key,
                proposal_id=_deterministic_proposal_id(req.scan_id, group_key),
                target_asset_refs=sorted(bucket.asset_refs),
                batch_consolidated_ids=bucket.consolidated_ids,
                duration_minutes=duration,
                urgency=urgency,
                priority_rank=(bucket.max_severity, len(bucket.consolidated_ids)),
                summary_context=summary,
            )
        )

    batches.sort(key=lambda b: (-b.priority_rank[0], -b.priority_rank[1], b.group_key))
    return batches[: cfg.max_proposals]
