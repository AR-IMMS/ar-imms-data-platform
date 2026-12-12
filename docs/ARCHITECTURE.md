# AR-IMMS Data Platform — Architecture

## 1. End-to-End Data Flow

> **Audit Event Convention:** Every worker stage (`extract`, `normalize`, `align`, `enrich`, `features`, `labels`, `dataset`, `evaluate`) publishes `dp.evt.<stage>.<completed|failed>.<run_id>` with its output `_MANIFEST.json` reference to `DP_EVENTS` upon finishing. These edges are omitted below for diagram clarity.

```mermaid
flowchart LR
  subgraph UP["Upstream Systems"]
    PROM["Prometheus (Metrics & SpanMetrics)"]
    LOKI["Loki (Logs)"]
    TEMPO["Tempo (Traces)"]
    CHAOS["chaos-runner (run.json, ground-truth.jsonl, events.jsonl)"]
  end

  subgraph BUS["NATS JetStream Backbone"]
    RUNS["DP_RUNS (Stream)"]
    TASKS["DP_TASKS (WorkQueue + Dedup)"]
    EVTS["DP_EVENTS (Audit & Fan-in Stream)"]
    KV["KV: dp_task_state (CAS Fan-in)"]
    DLQ["DP_DLQ (MaxDeliveries)"]
  end

  subgraph GO["Go Control & Ingestion Plane (dp binary, CGO-free)"]
    WATCH["run-watcher (GT-ready + settle delay)"]
    PLAN["planner (DAG + fan-in)"]
    EXT["extract workers (rate-limit, retry, chunk)"]
    NORM["normalize workers (Parquet + LeakageDenylist)"]
  end

  subgraph STORE["Storage Interface (v1: LocalFS | v2: S3/MinIO)"]
    L0[("L0 Raw: Immutable gz + sha256 (retains all telemetry)")]
    L1[("L1 Normalized: Long-format Parquet (denylist applied)")]
    L1GT[("L1 Ground Truth: experiments, fault_windows, gt_entities")]
    L2[("L2 Aligned: 15s UTC grid + obs_state + availability")]
    L3A[("L3a Features: set=v* (reads L2 only)")]
    L3B[("L3b Labels: primary + secondary windows (reads L1 GT only)")]
    L4[("L4 Datasets & Reports: manifest, splits, report.json/md")]
  end

  subgraph PY["Python Analytics & ML Plane (arimms_dp + DuckDB)"]
    ALIGN["align + obs_state + enrich (topology, Drain3 sha256_12)"]
    FEAT["feature engine (AlignedReader only)"]
    LABEL["label builder (GT only)"]
    DSET["dataset builder (grouped splits)"]
    EVAL["AD / RCA evaluator + Quality Gates"]
  end

  CHAOS --> WATCH
  WATCH --> RUNS
  RUNS --> PLAN
  EVTS --> PLAN
  PLAN <--> KV
  PLAN --> TASKS
  TASKS -. poison .-> DLQ

  PROM & LOKI & TEMPO & CHAOS --> EXT
  TASKS --> EXT --> L0
  L0 --> NORM
  TASKS --> NORM
  NORM --> L1
  NORM --> L1GT

  L1 --> ALIGN --> L2
  L2 --> FEAT --> L3A
  L1GT --> LABEL --> L3B

  L3A --> DSET
  L3B --> DSET
  DSET --> L4 --> EVAL
```

---

## 2. NATS JetStream WorkQueue & Crash-Recovery Topology

On NATS JetStream, a `WorkQueue` stream (`DP_TASKS`) enforces that consumer `FilterSubject`s are **strictly disjoint** (non-overlapping). Any overlapping filter (e.g., `dp.task.>`) is rejected both statically at validation time and by the NATS server.

Both Go and Python workers run a background heartbeat goroutine/task calling `msg.InProgress()` every `AckWait / 3` so long-running DuckDB/Drain3 or chunked extraction tasks are never spuriously redelivered.

```mermaid
flowchart TD
  W["run-watcher"] -->|"dp.runs.ready.RUN.EXP"| S_RUNS["Stream: DP_RUNS (Limits, 90d)"]
  S_RUNS -->|"durable: planner-runs"| P["Planner (stateless, scale N)"]
  S_EVTS["Stream: DP_EVENTS (Limits, 90d)"] -->|"durable: planner-evts"| P
  P <-->|"CAS revision check"| KV["KV: dp_task_state"]
  P -->|"Publish w/ Nats-Msg-Id = task_id"| S_TASKS["Stream: DP_TASKS (WorkQueue, Dedup 10m)"]

  S_TASKS -->|"filter: dp.task.extract.*"| C1["Go Extract Workers (MaxAckPending, Heartbeat)"]
  S_TASKS -->|"filter: dp.task.normalize.*"| C2["Go Normalize Workers (MaxAckPending, Heartbeat)"]
  S_TASKS -->|"filter: dp.task.align / enrich / features / labels"| C3["Python Workers (DuckDB, InProgress Heartbeat)"]
  S_TASKS -->|"filter: dp.task.dataset / evaluate"| C4["Python Eval Workers (InProgress Heartbeat)"]

  C1 & C2 & C3 & C4 -->|"Ack + dp.evt.STAGE.completed"| S_EVTS
  C1 & C2 & C3 & C4 -. "transient fail: NakWithDelay (backoff 10s..10m)" .-> S_TASKS
  S_TASKS -. "MaxDeliver = 6 exceeded" .-> S_DLQ["Stream: DP_DLQ (dp dlq list / retry)"]
```

---

## 3. Anti-Leakage Boundary & Dual-Window Label Flow

```mermaid
flowchart LR
  subgraph RAW["L0 Raw (Audit Trail - Immutable)"]
    R_TEL["Raw Metrics / Logs / Spans (includes chaos-runner, toxiproxy, /chaos/*)"]
    R_GT["Raw ground-truth.jsonl + events.jsonl"]
  end

  subgraph FEAT_PATH["Feature Path (Zero Access to GT)"]
    DENY["LeakageDenylist Filter (L0 -> L1)"]
    ALN["L2 Aligned (obs_state: observed | filled | gap | unsupported | not_applicable)"]
    FE["L3a Feature Engine (trailing windows only, import-linter blocked from labels)"]
  end

  subgraph LABEL_PATH["Label Path (GT Only)"]
    STAT["Status Gate"]
    TRAIN_OK["completed -> Train / Val / Test"]
    ENV_ONLY["effect_not_verified -> Excluded from Train, Eval Slice Only"]
    DROP["contaminated / aborted / dry_run -> Excluded"]
    W1["Label Set Primary: injected_at -> reverted_at"]
    W2["Label Set Secondary: effect_verified_at -> reverted_at + 60s"]
  end

  subgraph JOIN["L4 Dataset Manifest (Single Join Point)"]
    DS["Grouped Split by experiment_id (Join on experiment_key, entity_id, ts)"]
  end

  R_TEL --> DENY --> ALN --> FE --> DS
  R_GT --> STAT
  STAT --> TRAIN_OK
  STAT --> ENV_ONLY
  STAT --> DROP
  TRAIN_OK --> W1 & W2
  ENV_ONLY --> W1 & W2
  W1 & W2 --> DS
```
