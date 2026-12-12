# ADR-0004: NATS JetStream WorkQueue with Disjoint Consumer Filters & KV CAS Fan-in

- **Status:** Accepted
- **Date:** 2026-12-12

## Context
Multiple independent stages (`extract`, `normalize`, `align`, `enrich`, `features`, `labels`, `dataset`, `evaluate`) share a single durable task stream (`DP_TASKS`). NATS JetStream `WorkQueuePolicy` streams reject multiple durable consumers whose `FilterSubject` patterns overlap. Furthermore, long-running DuckDB/Drain3 or chunked HTTP tasks may exceed a short `AckWait`, and multiple planner replicas must not double-enqueue `align`.

## Decision
1. Enforce strictly disjoint `FilterSubject`s across all 8 consumers on `DP_TASKS`, validated statically by `bus.ValidateDisjointSubjects` and tested against an embedded `nats-server/v2`.
2. Deduplicate task enqueues via deterministic `TaskID` set on `Nats-Msg-Id` (`Duplicates: 10m`).
3. Both Go and Python workers send periodic `msg.InProgress()` heartbeats every `AckWait / 3`.
4. Perform DAG fan-in (`normalize.* -> align`) via optimistic CAS updates on `KV dp_task_state`, keeping `DP_EVENTS` as a 90-day replayable audit log and routing `MaxDeliver` failures to `DP_DLQ`.

## Consequences
- Horizontal scaling of any stage only requires running more worker replicas on that stage's durable consumer.
- Crash recovery and concurrent planners are safe without distributed locks.
