"""Offline tests for FeedbackFlywheelConsumer and verified-only Qdrant promotion."""

from __future__ import annotations

import pytest
from qdrant_client import QdrantClient

from contracts.v1 import IncidentCaseV1, OperatorFeedbackV1
from knowledge.feedback_consumer import (
    FEEDBACK_EVENT_TYPE,
    FeedbackFlywheelConsumer,
    InMemoryDriftStore,
    MongoDriftStore,
    build_incident_context_resolver,
    infer_knowledge_domain,
    parse_feedback_event,
)
from knowledge.indexer import KnowledgeIndexer
from knowledge.retriever import KnowledgeRetriever


def _make_consumer(archived: list[tuple[OperatorFeedbackV1, IncidentCaseV1]] | None = None):
    client = QdrantClient(location=":memory:")
    indexer = KnowledgeIndexer(client=client)
    retriever = KnowledgeRetriever(client=client)
    cb = (lambda fb, case: archived.append((fb, case))) if archived is not None else None
    consumer = FeedbackFlywheelConsumer(indexer=indexer, golden_archive_cb=cb)
    return consumer, indexer, retriever, client


def _envelope(payload: dict) -> dict:
    return {
        "event_id": "ev-fb-1",
        "event_type": FEEDBACK_EVENT_TYPE,
        "event_version": 1,
        "producer": "incidents",
        "occurred_at": "2026-12-21T02:00:00Z",
        "resource": {"type": "incidents.incident", "id": payload["incident_id"], "sequence": 4},
        "payload": payload,
        "context": {},
    }


def test_unverified_feedback_is_rejected_but_counted_for_drift():
    archived: list[tuple[OperatorFeedbackV1, IncidentCaseV1]] = []
    consumer, _, _, client = _make_consumer(archived)

    outcome = consumer.handle_event(
        _envelope(
            {
                "incident_id": "inc-unverified-1",
                "investigation_id": "inv-1",
                "label": "wrong_rca",
                "confirmed_root_cause": "Unverified guess",
                "effective_steps": ["Restart randomly"],
                "verified_by_engineer": False,
                "notes": "Just a hunch",
                "submitted_at": "2026-12-21T02:00:00Z",
            }
        )
    )

    assert outcome.indexed is False
    assert outcome.archived is False
    assert outcome.reason == "unverified_rejected_from_qdrant"
    assert archived == []
    assert not client.collection_exists("incident_cases")
    assert consumer.drift.wrong_rca == 1
    assert consumer.drift.unverified_total == 1
    assert consumer.drift.indexed_total == 0


def test_verified_feedback_indexes_incident_case_and_triggers_archive_callback():
    archived: list[tuple[OperatorFeedbackV1, IncidentCaseV1]] = []
    consumer, _, retriever, _ = _make_consumer(archived)

    outcome = consumer.handle_event(
        _envelope(
            {
                "incident_id": "inc-verified-1",
                "investigation_id": "inv-2",
                "label": "accurate",
                "confirmed_root_cause": "CRAC-01 compressor tripped causing rack thermal rise",
                "effective_steps": [
                    "Switch rack cooling loop to backup CRAC-02",
                    "Reset CRAC-01 breaker after pressure check",
                ],
                "verified_by_engineer": True,
                "notes": "Rack inlet temperature reached 34C",
                "submitted_at": "2026-12-21T02:05:00Z",
            }
        ),
        asset_type="cooling",
        rack_zone="rack:r1",
    )

    assert outcome.indexed is True
    assert outcome.archived is True
    assert outcome.case is not None
    assert outcome.case.verified_by_engineer is True
    assert len(archived) == 1
    assert consumer.drift.accurate == 1
    assert consumer.drift.verified_total == 1
    assert consumer.drift.indexed_total == 1

    hits = retriever.search(
        query="CRAC-01 compressor thermal rise rack inlet",
        collection="incident_cases",
        asset_type="cooling",
        limit=3,
    )
    assert len(hits) == 1
    assert hits[0]["incident_id"] == "inc-verified-1"
    assert "backup CRAC-02" in " ".join(hits[0]["effective_steps"])


def test_verified_false_positive_and_missing_root_cause_are_not_indexed():
    consumer, _, _, _ = _make_consumer()

    fp = consumer.handle_event(
        OperatorFeedbackV1(
            incident_id="inc-fp-1",
            label="false_positive",
            confirmed_root_cause="Scheduled maintenance burst",
            verified_by_engineer=True,
            submitted_at="2026-12-21T02:10:00Z",
        )
    )
    assert fp.indexed is False
    assert fp.reason == "false_positive_not_indexed_as_incident_case"

    missing = consumer.handle_event(
        OperatorFeedbackV1(
            incident_id="inc-miss-1",
            label="unhelpful_checklist",
            confirmed_root_cause=None,
            verified_by_engineer=True,
            submitted_at="2026-12-21T02:11:00Z",
        )
    )
    assert missing.indexed is False
    assert missing.reason == "missing_confirmed_root_cause"
    assert consumer.drift.as_dict()["false_positive"] == 1
    assert consumer.drift.as_dict()["unhelpful_checklist"] == 1


def test_parse_feedback_event_rejects_non_dict():
    with pytest.raises(ValueError):
        parse_feedback_event("not-a-dict")  # type: ignore[arg-type]


def test_verified_feedback_honors_event_asset_type_and_service_for_retrieval():
    """Core-backend events with asset_type=NODE must be searchable under NODE (not SERVER)."""
    consumer, _, retriever, _ = _make_consumer()
    outcome = consumer.handle_event(
        _envelope(
            {
                "incident_id": "inc-node-1",
                "investigation_id": "inv-node-1",
                "label": "accurate",
                "asset_type": "NODE",
                "service": "api",
                "confirmed_root_cause": "Worker pool exhaustion on edge node",
                "effective_steps": ["Drain connection queue", "Restart api worker"],
                "verified_by_engineer": True,
                "notes": "Timeout burst on edge API",
                "submitted_at": "2026-12-21T03:00:00Z",
            }
        )
    )
    assert outcome.indexed is True
    assert outcome.case is not None
    assert outcome.case.asset_type == "NODE"
    assert outcome.case.service == "api"

    hits = retriever.search(
        query="worker pool exhaustion edge api",
        collection="incident_cases",
        asset_type="NODE",
        service="api",
        limit=3,
    )
    assert len(hits) == 1
    assert hits[0]["incident_id"] == "inc-node-1"


@pytest.mark.asyncio
async def test_subscribe_feedback_nats_uses_jetstream_durable_consumer_and_acks(monkeypatch):
    import json
    import sys
    import types

    from knowledge.feedback_consumer import subscribe_feedback_nats

    captured: dict = {}

    class _FakeMsg:
        def __init__(self, data: bytes) -> None:
            self.data = data
            self.acked = False
            self.naked = False
            self.termed = False

        async def ack(self) -> None:
            self.acked = True

        async def nak(self) -> None:
            self.naked = True

        async def term(self) -> None:
            self.termed = True

    class _FakeJS:
        async def stream_info(self, name: str) -> dict:
            captured["stream_info"] = name
            return {"name": name}

        async def subscribe(self, subject: str, **kwargs) -> None:
            captured["subject"] = subject
            captured["kwargs"] = kwargs

    class _FakeNC:
        def jetstream(self) -> _FakeJS:
            return _FakeJS()

    async def _fake_connect(servers):
        captured["servers"] = servers
        return _FakeNC()

    fake_nats = types.SimpleNamespace(connect=_fake_connect)
    monkeypatch.setitem(sys.modules, "nats", fake_nats)

    consumer, _, _, _ = _make_consumer()
    await subscribe_feedback_nats(
        "nats://127.0.0.1:4222",
        consumer,
        durable_name="durable-fb",
        stream_name="INCIDENT_EVENTS",
    )

    assert captured["kwargs"]["stream"] == "INCIDENT_EVENTS"
    assert captured["kwargs"]["durable"] == "durable-fb"
    assert captured["kwargs"]["manual_ack"] is True

    cb = captured["kwargs"]["cb"]
    good_msg = _FakeMsg(
        json.dumps(
            _envelope(
                {
                    "incident_id": "inc-js-1",
                    "label": "accurate",
                    "asset_type": "NODE",
                    "confirmed_root_cause": "Disk full",
                    "verified_by_engineer": True,
                    "submitted_at": "2026-12-21T03:05:00Z",
                }
            )
        ).encode("utf-8")
    )
    await cb(good_msg)
    assert good_msg.acked is True and good_msg.naked is False and good_msg.termed is False

    bad_msg = _FakeMsg(b"{invalid-json")
    await cb(bad_msg)
    assert bad_msg.termed is True and bad_msg.naked is False and bad_msg.acked is False

    orig_handle = consumer.handle_event

    def _transient_boom(_payload):
        raise RuntimeError("qdrant temporarily unreachable")

    consumer.handle_event = _transient_boom  # type: ignore[method-assign]
    try:
        transient_msg = _FakeMsg(good_msg.data)
        await cb(transient_msg)
        assert transient_msg.naked is True and transient_msg.termed is False and transient_msg.acked is False
    finally:
        consumer.handle_event = orig_handle  # type: ignore[method-assign]


def test_build_incident_context_resolver_parses_sre_incident_detail():
    class _StubCore:
        def get_incident(self, incident_id: str) -> dict:
            assert incident_id == "inc-ctx-1"
            return {
                "incident_id": "inc-ctx-1",
                "title": "PostgreSQL connection pool exhausted on db-01",
                "severity": "high",
                "status": "RESOLVED",
                "rack_id": "rack-a01",
                "opened_at": "2027-01-01T10:00:00Z",
                "updated_at": "2027-01-01T10:45:00Z",
                "resolution_summary": "Terminated idle-in-transaction PIDs",
                "alerts": [
                    {
                        "rule_uid": "pg-conn-high",
                        "signal_class": "metric",
                        "labels": {
                            "alertname": "PostgresTooManyClients",
                            "service_name": "postgres",
                        },
                    },
                    {
                        "rule_uid": "pg-conn-high",
                        "signal_class": "metric",
                        "labels": {"alertname": "PostgresTooManyClients"},
                    },
                ],
            }

    resolver = build_incident_context_resolver(_StubCore(), env="prod")
    ctx = resolver("inc-ctx-1")

    assert ctx["env"] == "prod"
    assert ctx["rack_zone"] == "rack-a01"
    assert ctx["service"] == "postgres"
    assert ctx["resolution_time_minutes"] == 45
    assert "[HIGH] PostgreSQL connection pool exhausted on db-01" in ctx["symptoms_summary"]
    assert "PostgresTooManyClients (metric)" in ctx["symptoms_summary"]
    assert ctx["symptoms_summary"].count("PostgresTooManyClients") == 1
    assert "Resolution: Terminated idle-in-transaction PIDs" in ctx["symptoms_summary"]


def test_context_resolver_enriches_symptoms_when_notes_missing_and_indexes_retrievably():
    client = QdrantClient(location=":memory:")
    indexer = KnowledgeIndexer(client=client)
    retriever = KnowledgeRetriever(client=client)

    class _StubCore:
        def get_incident(self, _incident_id: str) -> dict:
            return {
                "title": "NVMe queue timeout causing read-only remount",
                "severity": "critical",
                "status": "CLOSED",
                "rack_id": "rack-s02",
                "opened_at": "2027-01-01T08:00:00Z",
                "updated_at": "2027-01-01T09:10:00Z",
                "alerts": [
                    {
                        "signal_class": "log",
                        "labels": {"alertname": "NvmeReadOnlyFS", "service": "storage-node"},
                    }
                ],
            }

    consumer = FeedbackFlywheelConsumer(
        indexer=indexer,
        context_resolver=build_incident_context_resolver(_StubCore()),
    )
    outcome = consumer.handle_event(
        _envelope(
            {
                "incident_id": "inc-nvme-1",
                "label": "accurate",
                "asset_type": "STORAGE",
                "confirmed_root_cause": "Faulty NVMe controller lane",
                "effective_steps": ["Drain workload", "Replace NVMe drive"],
                "verified_by_engineer": True,
                "notes": None,
                "submitted_at": "2027-01-01T09:15:00Z",
            }
        )
    )

    assert outcome.indexed is True
    assert outcome.case is not None
    assert "NVMe queue timeout causing read-only remount" in outcome.case.symptoms_summary
    assert "NvmeReadOnlyFS (log)" in outcome.case.symptoms_summary
    assert outcome.case.rack_zone == "rack-s02"
    assert outcome.case.service == "storage-node"
    assert outcome.case.resolution_time_minutes == 70

    hits = retriever.search(
        query="NVMe queue timeout read-only remount",
        collection="incident_cases",
        asset_type="STORAGE",
        limit=3,
    )
    assert len(hits) == 1
    assert hits[0]["incident_id"] == "inc-nvme-1"


def test_context_resolver_merges_notes_without_duplication_and_degrades_on_error():
    consumer, _, _, _ = _make_consumer()
    consumer.context_resolver = lambda _id: {
        "symptoms_summary": "[HIGH] High CPU load on edge-01. Alerts: CpuSat (metric)",
    }

    merged = consumer.handle_event(
        _envelope(
            {
                "incident_id": "inc-merge-1",
                "label": "accurate",
                "confirmed_root_cause": "Runaway exporter loop",
                "effective_steps": ["Restart exporter"],
                "verified_by_engineer": True,
                "notes": "Triggered right after config push",
                "submitted_at": "2027-01-01T12:00:00Z",
            }
        )
    )
    assert merged.case is not None
    assert (
        merged.case.symptoms_summary
        == "[HIGH] High CPU load on edge-01. Alerts: CpuSat (metric) | Engineer notes: Triggered right after config push"
    )

    deduped = consumer.handle_event(
        _envelope(
            {
                "incident_id": "inc-dedup-1",
                "label": "accurate",
                "confirmed_root_cause": "Runaway exporter loop",
                "effective_steps": ["Restart exporter"],
                "verified_by_engineer": True,
                "notes": "High CPU load on edge-01",
                "submitted_at": "2027-01-01T12:05:00Z",
            }
        )
    )
    assert deduped.case is not None
    assert "Engineer notes:" not in deduped.case.symptoms_summary

    def _boom(_id: str) -> dict:
        raise RuntimeError("core-backend timeout")

    consumer.context_resolver = _boom
    degraded = consumer.handle_event(
        _envelope(
            {
                "incident_id": "inc-degrade-1",
                "label": "accurate",
                "confirmed_root_cause": "NIC flap",
                "effective_steps": ["Swap SFP module"],
                "verified_by_engineer": True,
                "notes": "Fallback engineer note",
                "submitted_at": "2027-01-01T12:10:00Z",
            }
        )
    )
    assert degraded.indexed is True
    assert degraded.case is not None
    assert degraded.case.symptoms_summary == "Fallback engineer note"


def test_feedback_node_general_case_matches_server_asset_and_specific_domain_filters():
    """Core-backend emits asset_type=NODE & domain=general; queries may ask SERVER/ASSET/storage."""
    consumer, _, retriever, _ = _make_consumer()
    outcome = consumer.handle_event(
        _envelope(
            {
                "incident_id": "inc-alias-1",
                "label": "accurate",
                "asset_type": "NODE",
                "confirmed_root_cause": "Disk IOPS saturation during compaction",
                "effective_steps": ["Throttle compaction concurrency"],
                "verified_by_engineer": True,
                "notes": "High disk await latency on node-01",
                "submitted_at": "2027-01-01T13:00:00Z",
            }
        )
    )
    assert outcome.indexed is True

    for query_asset in ("NODE", "SERVER", "ASSET"):
        hits = retriever.search(
            query="disk IOPS saturation compaction latency",
            collection="incident_cases",
            asset_type=query_asset,
            domain="storage",
            limit=3,
        )
        assert len(hits) == 1, f"Expected hit for asset_type={query_asset}, domain=storage"
        assert hits[0]["incident_id"] == "inc-alias-1"


def test_infer_knowledge_domain_covers_all_9_domains_and_general():
    assert infer_knowledge_domain("CRAC inlet temperature 35C rack cooling fan dead", asset_type="RACK") == "thermal_power"
    assert infer_knowledge_domain("NVMe timeout remounted read-only EROFS inode ENOSPC", asset_type="STORAGE") == "storage"
    assert infer_knowledge_domain("PostgreSQL too many clients connection pool lock wait", asset_type="DATABASE") == "database"
    assert infer_knowledge_domain("CoreDNS SERVFAIL rx_dropped TCP retransmit", asset_type="NETWORK") == "network"
    assert infer_knowledge_domain("Container OOMKilled exit 137 crashloop pod", asset_type="WORKLOAD") == "container"
    assert infer_knowledge_domain("TLS x509 certificate expired 401 unauthorized token revoked", asset_type="SECURITY") == "security"
    assert infer_knowledge_domain("Canary rollout regression after bad config deploy", asset_type="WORKLOAD") == "deployment_change"
    assert infer_knowledge_domain("Stale missing telemetry collector gap heartbeat absent", asset_type="NODE") == "observability"
    assert infer_knowledge_domain("High CPU load average scheduler throttling runaway process", asset_type="NODE") == "compute"
    assert infer_knowledge_domain("Unusual ticket note with no matching signal", asset_type="NODE") == "general"


def test_drift_stores_deduplicate_by_event_id():
    mem = InMemoryDriftStore()
    mem.record(label="accurate", verified=True, indexed=True, incident_id="inc-1", event_id="ev-dup-1")
    mem.record(label="accurate", verified=True, indexed=True, incident_id="inc-1", event_id="ev-dup-1")
    mem.record(label="wrong_rca", verified=False, indexed=False, incident_id="inc-2", event_id="ev-dup-2")
    assert mem.snapshot()["accurate"] == 1
    assert mem.snapshot()["indexed_total"] == 1
    assert mem.snapshot()["wrong_rca"] == 1

    class _DupErr(Exception):
        code = 11000

    class _FakeDedupCol:
        def __init__(self) -> None:
            self.ids: set[str] = set()

        def create_index(self, *_args, **_kwargs) -> None:
            return None

        def insert_one(self, doc: dict) -> None:
            if doc["_id"] in self.ids:
                raise _DupErr("E11000 duplicate key error")
            self.ids.add(doc["_id"])

    class _FakeCounterCol:
        def __init__(self) -> None:
            self.doc: dict[str, int] = {}

        def update_one(self, _flt: dict, update: dict, upsert: bool = False) -> None:
            _ = upsert
            for k, v in update.get("$inc", {}).items():
                self.doc[k] = self.doc.get(k, 0) + v

        def find_one(self, _flt: dict) -> dict[str, int]:
            return dict(self.doc)

    counter_col = _FakeCounterCol()
    dedup_col = _FakeDedupCol()

    class _FakeClient:
        def __getitem__(self, _db: str) -> dict:
            return {
                "ai_feedback_drift_counters": counter_col,
                "ai_feedback_drift_events": dedup_col,
            }

    mongo = MongoDriftStore("mongodb://unused", client=_FakeClient())
    mongo.record(label="accurate", verified=True, indexed=True, incident_id="inc-1", event_id="ev-m-1")
    mongo.record(label="accurate", verified=True, indexed=True, incident_id="inc-1", event_id="ev-m-1")
    snap = mongo.snapshot()
    assert snap["accurate"] == 1
    assert snap["verified_total"] == 1
    assert snap["indexed_total"] == 1

    consumer, _, retriever, _ = _make_consumer()
    consumer.drift_store = mongo
    consumer.handle_event(
        _envelope({
            "incident_id": "inc-dom-1",
            "label": "accurate",
            "asset_type": "NODE",
            "confirmed_root_cause": "PostgreSQL connection pool exhausted by deadlock",
            "effective_steps": ["Terminate idle transactions"],
            "verified_by_engineer": True,
            "notes": "Too many clients on db-01",
            "submitted_at": "2027-01-02T10:00:00Z",
        })
    )
    hits = retriever.search(query="PostgreSQL deadlock", collection="incident_cases", domain="database", limit=2)
    assert len(hits) == 1
    assert hits[0]["domain"] == "database"
