"""Offline tests for FeedbackFlywheelConsumer and verified-only Qdrant promotion."""

from __future__ import annotations

import pytest
from qdrant_client import QdrantClient

from contracts.v1 import IncidentCaseV1, OperatorFeedbackV1
from knowledge.feedback_consumer import (
    FEEDBACK_EVENT_TYPE,
    FeedbackFlywheelConsumer,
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
