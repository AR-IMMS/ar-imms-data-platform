"""Feedback flywheel consumer turning verified operator feedback into trusted memory.

Accepts either a ``core-backend`` ``BusinessFactEnvelope`` for
``incidents.feedback.submitted`` (v1) or a direct ``OperatorFeedbackV1`` payload.
Only records with ``verified_by_engineer=True`` enter Qdrant ``incident_cases``;
unverified feedback is counted for drift monitoring and rejected from indexing.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from contracts.v1 import (
    DriftStorePort,
    IncidentCaseV1,
    KnowledgeDomain,
    OperatorFeedbackV1,
)
from knowledge.flywheel import promote_verified_incident
from knowledge.indexer import KnowledgeIndexer

logger = logging.getLogger(__name__)

FEEDBACK_NATS_SUBJECT = "incidents.feedback.submitted.v1"
FEEDBACK_EVENT_TYPE = "incidents.feedback.submitted"
DEFAULT_DRIFT_COLLECTION = "ai_feedback_drift_counters"
DEFAULT_DRIFT_DEDUP_COLLECTION = "ai_feedback_drift_events"
_VALID_KNOWLEDGE_DOMAINS: frozenset[str] = frozenset({
    "compute",
    "storage",
    "network",
    "database",
    "container",
    "thermal_power",
    "security",
    "deployment_change",
    "observability",
    "general",
})
_DOMAIN_KEYWORDS: dict[KnowledgeDomain, tuple[str, ...]] = {
    "thermal_power": (
        "crac",
        "inlet",
        "thermal",
        "cooling",
        "pdu",
        "fan",
        "ups",
        "overheat",
        "temperature",
        "nhiệt độ",
        "quạt",
        "lọc bụi",
    ),
    "storage": (
        "nvme",
        "disk",
        "inode",
        "enospc",
        "erofs",
        "filesystem",
        "iops",
        "read-only",
        "readonly",
        "ext4",
        "no space left",
    ),
    "database": (
        "postgres",
        "postgresql",
        "mongodb",
        "redis",
        "oplog",
        "deadlock",
        "maxmemory",
        "evict",
        "too many clients",
        "connection pool",
        "replication lag",
        "lock wait",
    ),
    "network": (
        "dns",
        "coredns",
        "servfail",
        "packet drop",
        "rx_dropped",
        "retransmit",
        "bgp",
        "nic",
        "flap",
        "sfp",
        "connection reset",
    ),
    "container": (
        "oomkilled",
        "exit 137",
        "exit code 137",
        "container",
        "pod",
        "crashloop",
        "cgroup",
        "docker",
        "kubernetes",
    ),
    "security": (
        "tls",
        "x509",
        "cert",
        "certificate",
        "401",
        "unauthorized",
        "token revoked",
        "auth",
        "handshake",
    ),
    "deployment_change": (
        "rollout",
        "deploy",
        "canary",
        "regression",
        "bad config",
        "config push",
        "release",
    ),
    "observability": (
        "telemetry",
        "heartbeat",
        "scrape",
        "collector gap",
        "otlp",
        "stale",
        "exporter",
        "missing metric",
    ),
    "compute": (
        "cpu",
        "load average",
        "scheduler throttling",
        "runaway process",
        "saturation",
    ),
}


def infer_knowledge_domain(
    text: str,
    *,
    asset_type: str | None = None,
    service: str | None = None,
) -> KnowledgeDomain:
    """Deterministically classify an incident case into a canonical ``KnowledgeDomain``."""
    haystack = f"{text} {service or ''}".lower()
    asset_upper = (asset_type or "").strip().upper()
    scores: dict[KnowledgeDomain, int] = {}
    for domain, keywords in _DOMAIN_KEYWORDS.items():
        score = sum(1 for kw in keywords if kw in haystack)
        if score > 0:
            scores[domain] = score

    if asset_upper in {"COOLING", "PDU"} and scores.get("thermal_power", 0) > 0:
        scores["thermal_power"] += 2
    elif asset_upper == "RACK" and any(k in haystack for k in ("thermal", "fan", "temp", "inlet", "crac", "nhiệt", "quạt")):
        scores["thermal_power"] = scores.get("thermal_power", 0) + 2
    elif asset_upper == "STORAGE":
        scores["storage"] = scores.get("storage", 0) + 1
    elif asset_upper == "DATABASE":
        scores["database"] = scores.get("database", 0) + 1
    elif asset_upper == "NETWORK":
        scores["network"] = scores.get("network", 0) + 1
    elif asset_upper == "SECURITY":
        scores["security"] = scores.get("security", 0) + 1

    if not scores:
        return "general"
    return max(scores.items(), key=lambda item: item[1])[0]

GoldenArchiveCallback = Callable[[OperatorFeedbackV1, IncidentCaseV1], None]
CaseContextResolver = Callable[[str], dict[str, Any]]


def _parse_iso_datetime(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None


def build_incident_context_resolver(
    core_client: Any,
    *,
    env: str = "prod",
) -> CaseContextResolver:
    """Build a read-only ``CaseContextResolver`` backed by ``core-backend`` SRE APIs."""

    def _resolve(incident_id: str) -> dict[str, Any]:
        try:
            detail = core_client.get_incident(incident_id)
        except Exception as exc:
            logger.warning(
                "Failed to resolve incident context for feedback incident=%s: %s",
                incident_id,
                exc,
            )
            return {}
        if not isinstance(detail, dict):
            return {}

        title = str(detail.get("title") or "").strip()
        severity = str(detail.get("severity") or "").strip().upper()
        status = str(detail.get("status") or "").strip().upper()
        rack_id = str(detail.get("rack_id") or "").strip() or None
        resolution_summary = str(detail.get("resolution_summary") or "").strip()

        alert_names: list[str] = []
        service: str | None = None
        raw_alerts = detail.get("alerts")
        if isinstance(raw_alerts, list):
            for alert in raw_alerts:
                if not isinstance(alert, dict):
                    continue
                labels = alert.get("labels") if isinstance(alert.get("labels"), dict) else {}
                if service is None:
                    svc = str(labels.get("service_name") or labels.get("service") or "").strip()
                    if svc:
                        service = svc
                name = str(labels.get("alertname") or alert.get("rule_uid") or "").strip()
                sig = str(alert.get("signal_class") or "").strip()
                descriptor = f"{name} ({sig})" if name and sig else (name or sig)
                if descriptor and descriptor not in alert_names:
                    alert_names.append(descriptor)
                if len(alert_names) >= 5:
                    break

        parts: list[str] = []
        if title:
            parts.append(f"[{severity}] {title}" if severity else title)
        elif severity:
            parts.append(f"[{severity}]")
        if alert_names:
            parts.append(f"Alerts: {', '.join(alert_names)}")
        if resolution_summary:
            parts.append(f"Resolution: {resolution_summary}")

        symptoms = ". ".join(parts).strip()
        if len(symptoms) > 1000:
            symptoms = symptoms[:997].rstrip() + "..."

        resolution_time_minutes: int | None = None
        if status in {"RESOLVED", "CLOSED"}:
            opened_dt = _parse_iso_datetime(detail.get("opened_at"))
            updated_dt = _parse_iso_datetime(detail.get("updated_at"))
            if opened_dt is not None and updated_dt is not None and updated_dt >= opened_dt:
                resolution_time_minutes = max(
                    1, int((updated_dt - opened_dt).total_seconds() // 60)
                )

        resolved: dict[str, Any] = {"env": env}
        if symptoms:
            resolved["symptoms_summary"] = symptoms
        if rack_id:
            resolved["rack_zone"] = rack_id
        if service:
            resolved["service"] = service
        if resolution_time_minutes is not None:
            resolved["resolution_time_minutes"] = resolution_time_minutes
        return resolved

    return _resolve


@dataclass(frozen=True)
class FeedbackOutcome:
    """Result of processing a single operator feedback event."""

    incident_id: str
    label: str
    verified_by_engineer: bool
    indexed: bool
    archived: bool
    reason: str
    case: IncidentCaseV1 | None = None


@dataclass
class DriftCounters:
    """In-memory drift counters keyed by ``OperatorFeedbackV1.label``."""

    accurate: int = 0
    false_positive: int = 0
    wrong_rca: int = 0
    unhelpful_checklist: int = 0
    verified_total: int = 0
    unverified_total: int = 0
    indexed_total: int = 0

    def record(self, label: str, *, verified: bool, indexed: bool) -> None:
        if hasattr(self, label):
            setattr(self, label, int(getattr(self, label)) + 1)
        if verified:
            self.verified_total += 1
        else:
            self.unverified_total += 1
        if indexed:
            self.indexed_total += 1

    def as_dict(self) -> dict[str, int]:
        return {
            "accurate": self.accurate,
            "false_positive": self.false_positive,
            "wrong_rca": self.wrong_rca,
            "unhelpful_checklist": self.unhelpful_checklist,
            "verified_total": self.verified_total,
            "unverified_total": self.unverified_total,
            "indexed_total": self.indexed_total,
        }


def parse_feedback_event(raw: dict[str, Any] | OperatorFeedbackV1) -> OperatorFeedbackV1:
    """Normalize a ``BusinessFactEnvelope`` or raw dict into ``OperatorFeedbackV1``."""
    if isinstance(raw, OperatorFeedbackV1):
        return raw
    if not isinstance(raw, dict):
        raise ValueError("feedback event must be a dict or OperatorFeedbackV1")
    payload = raw.get("payload") if raw.get("event_type") == FEEDBACK_EVENT_TYPE else raw
    if not isinstance(payload, dict):
        raise ValueError("feedback envelope is missing object 'payload'")
    data = dict(payload)
    data.setdefault("schema", "OperatorFeedbackV1")
    return OperatorFeedbackV1.model_validate(data)


class InMemoryDriftStore:
    """Thread-safe in-memory ``DriftStorePort`` for unit tests and local fallback."""

    def __init__(self) -> None:
        self._counters = DriftCounters()
        self._seen_event_ids: set[str] = set()

    def record(
        self,
        *,
        label: str,
        verified: bool,
        indexed: bool,
        incident_id: str,
        domain: str = "general",
        event_id: str | None = None,
    ) -> None:
        _ = (incident_id, domain)
        eid = (event_id or "").strip()
        if eid:
            if eid in self._seen_event_ids:
                return
            self._seen_event_ids.add(eid)
        self._counters.record(label, verified=verified, indexed=indexed)

    def snapshot(self) -> dict[str, int]:
        return self._counters.as_dict()


class MongoDriftStore:
    """Persistent MongoDB ``DriftStorePort`` surviving service restarts with event dedup."""

    def __init__(
        self,
        mongodb_uri: str,
        *,
        db_name: str = "ar_imms_core",
        collection_name: str = DEFAULT_DRIFT_COLLECTION,
        dedup_collection_name: str = DEFAULT_DRIFT_DEDUP_COLLECTION,
        client: Any | None = None,
    ) -> None:
        if client is None:
            from pymongo import MongoClient  # lazy optional dependency

            client = MongoClient(mongodb_uri, serverSelectionTimeoutMS=5000)
        db = client[db_name]
        self._col = db[collection_name]
        self._dedup_col = db[dedup_collection_name]
        try:
            self._dedup_col.create_index("created_at", expireAfterSeconds=30 * 86400)
        except Exception as exc:
            logger.debug("Skipping TTL index setup on %s: %s", dedup_collection_name, exc)

    def _is_duplicate_error(self, exc: Exception) -> bool:
        if getattr(exc, "code", None) == 11000:
            return True
        name = type(exc).__name__.lower()
        return "duplicatekey" in name or "duplicate" in str(exc).lower()

    def record(
        self,
        *,
        label: str,
        verified: bool,
        indexed: bool,
        incident_id: str,
        domain: str = "general",
        event_id: str | None = None,
    ) -> None:
        eid = (event_id or "").strip()
        if eid:
            try:
                self._dedup_col.insert_one({
                    "_id": eid,
                    "incident_id": incident_id,
                    "domain": domain,
                    "created_at": datetime.now(timezone.utc),
                })
            except Exception as exc:
                if self._is_duplicate_error(exc):
                    logger.info("Skipping duplicate drift event_id=%s incident=%s", eid, incident_id)
                    return
                raise
        inc: dict[str, int] = {}
        if label in {"accurate", "false_positive", "wrong_rca", "unhelpful_checklist"}:
            inc[label] = 1
        inc["verified_total" if verified else "unverified_total"] = 1
        if indexed:
            inc["indexed_total"] = 1
        self._col.update_one({"_id": "global"}, {"$inc": inc}, upsert=True)

    def snapshot(self) -> dict[str, int]:
        doc = self._col.find_one({"_id": "global"}) or {}
        keys = (
            "accurate",
            "false_positive",
            "wrong_rca",
            "unhelpful_checklist",
            "verified_total",
            "unverified_total",
            "indexed_total",
        )
        return {k: int(doc.get(k, 0)) for k in keys}


def render_prometheus_drift_metrics(snapshot: dict[str, int]) -> str:
    """Expose drift counters in Prometheus text exposition format."""
    lines = [
        "# HELP arimms_ai_feedback_total Total operator feedback events by category.",
        "# TYPE arimms_ai_feedback_total counter",
    ]
    for label in ("accurate", "false_positive", "wrong_rca", "unhelpful_checklist"):
        lines.append(f'arimms_ai_feedback_total{{label="{label}"}} {int(snapshot.get(label, 0))}')
    lines.extend([
        "# HELP arimms_ai_feedback_indexed_total Total verified feedback cases indexed into Qdrant.",
        "# TYPE arimms_ai_feedback_indexed_total counter",
        f'arimms_ai_feedback_indexed_total {int(snapshot.get("indexed_total", 0))}',
        "# HELP arimms_ai_feedback_verified_total Total verified vs unverified feedback events.",
        "# TYPE arimms_ai_feedback_verified_total counter",
        f'arimms_ai_feedback_verified_total{{verified="true"}} {int(snapshot.get("verified_total", 0))}',
        f'arimms_ai_feedback_verified_total{{verified="false"}} {int(snapshot.get("unverified_total", 0))}',
        "",
    ])
    return "\n".join(lines)


@dataclass
class FeedbackFlywheelConsumer:
    """Processes operator feedback while preventing memory poisoning in Qdrant."""

    indexer: KnowledgeIndexer
    collection: str = "incident_cases"
    golden_archive_cb: GoldenArchiveCallback | None = None
    context_resolver: CaseContextResolver | None = None
    drift: DriftCounters = field(default_factory=DriftCounters)
    drift_store: DriftStorePort | None = None

    def _record_drift(
        self,
        label: str,
        *,
        verified: bool,
        indexed: bool,
        incident_id: str,
        domain: str = "general",
        event_id: str | None = None,
    ) -> None:
        self.drift.record(label, verified=verified, indexed=indexed)
        if self.drift_store is not None:
            try:
                self.drift_store.record(
                    label=label,
                    verified=verified,
                    indexed=indexed,
                    incident_id=incident_id,
                    domain=domain,
                    event_id=event_id,
                )
            except Exception as exc:
                logger.warning("Persistent drift store record failed: %s", exc)

    def handle_event(
        self,
        raw_event: dict[str, Any] | OperatorFeedbackV1,
        *,
        asset_type: str = "server",
        service: str | None = None,
        rack_zone: str | None = None,
        env: str = "prod",
        symptoms_summary: str | None = None,
        resolution_time_minutes: int | None = None,
    ) -> FeedbackOutcome:
        """Process one feedback event, update drift counters, and index if verified."""
        event_id = (
            str(raw_event.get("event_id") or "").strip() or None
            if isinstance(raw_event, dict)
            else None
        )
        feedback = parse_feedback_event(raw_event)

        if not feedback.verified_by_engineer:
            self._record_drift(
                feedback.label,
                verified=False,
                indexed=False,
                incident_id=feedback.incident_id,
                event_id=event_id,
            )
            return FeedbackOutcome(
                incident_id=feedback.incident_id,
                label=feedback.label,
                verified_by_engineer=False,
                indexed=False,
                archived=False,
                reason="unverified_rejected_from_qdrant",
            )

        if feedback.label == "false_positive":
            self._record_drift(
                feedback.label,
                verified=True,
                indexed=False,
                incident_id=feedback.incident_id,
                event_id=event_id,
            )
            return FeedbackOutcome(
                incident_id=feedback.incident_id,
                label=feedback.label,
                verified_by_engineer=True,
                indexed=False,
                archived=False,
                reason="false_positive_not_indexed_as_incident_case",
            )

        root_cause = (feedback.confirmed_root_cause or "").strip()
        if not root_cause:
            self._record_drift(
                feedback.label,
                verified=True,
                indexed=False,
                incident_id=feedback.incident_id,
                event_id=event_id,
            )
            return FeedbackOutcome(
                incident_id=feedback.incident_id,
                label=feedback.label,
                verified_by_engineer=True,
                indexed=False,
                archived=False,
                reason="missing_confirmed_root_cause",
            )

        resolved_ctx: dict[str, Any] = {}
        if self.context_resolver is not None:
            try:
                candidate = self.context_resolver(feedback.incident_id)
                if isinstance(candidate, dict):
                    resolved_ctx = candidate
            except Exception as exc:
                logger.warning(
                    "Context resolver failed for feedback incident=%s: %s",
                    feedback.incident_id,
                    exc,
                )
        resolved_asset_type = (
            str(resolved_ctx.get("asset_type") or feedback.asset_type or asset_type).strip()
            or "SERVER"
        )
        resolved_service = resolved_ctx.get("service") or feedback.service or service
        base_summary = str(
            resolved_ctx.get("symptoms_summary") or symptoms_summary or ""
        ).strip()
        notes = (feedback.notes or "").strip()
        if base_summary and notes and notes.lower() not in base_summary.lower():
            merged_summary = f"{base_summary} | Engineer notes: {notes}"[:1200]
        else:
            merged_summary = (
                base_summary
                or notes
                or f"Incident {feedback.incident_id} ({feedback.label})"
            )
        ctx_domain = str(resolved_ctx.get("domain") or "").strip().lower()
        resolved_domain: KnowledgeDomain = (
            ctx_domain  # type: ignore[assignment]
            if ctx_domain in _VALID_KNOWLEDGE_DOMAINS and ctx_domain != "general"
            else infer_knowledge_domain(
                f"{merged_summary} {root_cause} {' '.join(feedback.effective_steps)}",
                asset_type=resolved_asset_type,
                service=resolved_service,
            )
        )
        case = IncidentCaseV1(
            incident_id=feedback.incident_id,
            asset_type=resolved_asset_type,
            service=resolved_service,
            domain=resolved_domain,
            rack_zone=resolved_ctx.get("rack_zone", rack_zone),
            env=str(resolved_ctx.get("env") or env),
            symptoms_summary=merged_summary,
            confirmed_root_cause=root_cause,
            effective_steps=list(feedback.effective_steps),
            resolution_time_minutes=resolved_ctx.get(
                "resolution_time_minutes", resolution_time_minutes
            ),
            verified_by_engineer=True,
        )

        promote_verified_incident(self.indexer, case, collection=self.collection)

        archived = False
        if self.golden_archive_cb is not None:
            self.golden_archive_cb(feedback, case)
            archived = True

        self._record_drift(
            feedback.label,
            verified=True,
            indexed=True,
            incident_id=feedback.incident_id,
            domain=resolved_domain,
            event_id=event_id,
        )
        return FeedbackOutcome(
            incident_id=feedback.incident_id,
            label=feedback.label,
            verified_by_engineer=True,
            indexed=True,
            archived=archived,
            reason="verified_and_indexed",
            case=case,
        )


async def subscribe_feedback_nats(
    nats_url: str,
    consumer: FeedbackFlywheelConsumer,
    *,
    subject: str = FEEDBACK_NATS_SUBJECT,
    queue_group: str = "arimms-feedback-flywheel",
    durable_name: str = "arimms-feedback-flywheel",
    stream_name: str = "INCIDENT_EVENTS",
) -> Any:
    """Subscribe to ``incidents.feedback.submitted.v1`` via NATS JetStream durable consumer.

    Ensures feedback events are retained across ``sre-agent`` restarts and acknowledged
    explicitly after Qdrant indexing or rejection. Returns the active NATS client.
    """
    import nats  # type: ignore[import-not-found]

    nc = await nats.connect(servers=[nats_url])
    js = nc.jetstream()
    try:
        await js.stream_info(stream_name)
    except Exception:
        try:
            await js.add_stream(name=stream_name, subjects=[subject])
        except Exception as exc:
            logger.debug("JetStream stream ensure skipped for %s: %s", stream_name, exc)

    async def _on_message(msg: Any) -> None:
        try:
            decoded = json.loads(msg.data.decode("utf-8"))
            outcome = await asyncio.to_thread(consumer.handle_event, decoded)
            logger.info(
                "Processed feedback incident=%s label=%s indexed=%s reason=%s",
                outcome.incident_id,
                outcome.label,
                outcome.indexed,
                outcome.reason,
            )
            if hasattr(msg, "ack"):
                await msg.ack()
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError, KeyError, TypeError) as exc:
            # Permanent malformed payload: terminate so JetStream does not infinite-loop.
            logger.error("Dropping malformed feedback payload on %s: %s", subject, exc)
            if hasattr(msg, "term"):
                try:
                    await msg.term()
                except Exception as term_exc:
                    logger.warning("Failed to term malformed message on %s: %s", subject, term_exc)
            elif hasattr(msg, "ack"):
                try:
                    await msg.ack()
                except Exception as ack_exc:
                    logger.warning("Failed to ack malformed message on %s: %s", subject, ack_exc)
        except Exception:
            # Transient error (e.g., Qdrant/network): nak for redelivery.
            logger.exception("Transient failure processing feedback message on %s", subject)
            if hasattr(msg, "nak"):
                try:
                    await msg.nak()
                except Exception as nak_exc:
                    logger.warning("Failed to nak message on %s: %s", subject, nak_exc)

    await js.subscribe(
        subject,
        stream=stream_name,
        durable=durable_name,
        queue=queue_group,
        manual_ack=True,
        cb=_on_message,
    )
    return nc
