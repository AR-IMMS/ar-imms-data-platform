# AR-IMMS Data Platform — Operations Runbook

## 1. Local Offline End-to-End Pipeline (No Docker / No NATS)

```sh
make check          # Go build + validate + Go tests + Python tests + lint-imports + full e2e-local
make e2e-local      # Runs Go run-local, Python synth + run-local + dataset + evaluate + replay-normalize
```

Outputs generated under `.local-data/` (override with `DATA_ROOT=...`):
- `evaluations/quality-run-synth-01/quality.json`
- `datasets/ds-synth-01/{manifest.json,splits.parquet}`
- `evaluations/eval-synth-01/{report.json,report.md}`

---

## 2. Running Live with `ar-imms-infra` (Docker Compose + JetStream)

Ensure the `ar-imms-infra` stack is up (`ar-imms_observability` network exists), then start the data platform with the observability overlay:

```sh
make up-obs         # docker compose -f compose.yaml -f compose.observability.yaml up -d --build
```

For standalone JetStream testing without `ar-imms-infra`:

```sh
make up             # docker compose -f compose.yaml up -d --build
make down           # stops containers without removing volumes
```

Watch or backfill `chaos-runner/runs/`:

```sh
dp watch --runs-dir ../ar-imms-infra/tools/chaos-runner/runs --nats-url nats://127.0.0.1:4222
# Or one-shot backfill for existing completed runs:
dp backfill --runs-dir ../ar-imms-infra/tools/chaos-runner/runs --nats-url nats://127.0.0.1:4222
```

> **Retention Reminder:** Upstream Loki keeps 7 days (168h). Extract runs promptly or run `dp backfill` before 5 days elapse (`watch` logs warnings past 5 days).

---

## 3. Replaying from Immutable L0 Raw (`--from-stage normalize`)

When updating `definitions/leakage/denylist.yaml`, `definitions/topology/default.yaml`, or `definitions/features/v1.yaml`, recompute directly from on-disk L0 snapshots with **0 upstream API calls**:

```sh
# Local offline mode:
make replay-normalize RUN_ID=run-fixture-01

# Via NATS JetStream (re-enqueues normalize.* tasks onto DP_TASKS):
dp replay --from-stage normalize --run-id <run_id> --nats-url nats://127.0.0.1:4222 --data-root ./data
```

---

## 4. Dead-Letter Queue (DLQ) Inspection & Retry

Tasks exceeding `MaxDeliver` (6) or throwing permanent errors are captured in `DP_DLQ`:

```sh
dp dlq list --nats-url nats://127.0.0.1:4222
dp dlq retry --nats-url nats://127.0.0.1:4222                     # retry all
dp dlq retry --nats-url nats://127.0.0.1:4222 --task-id <task_id> # retry specific task
```

---

## 5. Crash Recovery & Cluster Scaling

- **Crash safety:** Workers write `.<name>.tmp-*`, `fsync`, rename, and write `_MANIFEST.json` last. Uncommitted temp files older than `2 * AckWait` are ignored by readers and cleaned by `storage.CleanStaleTemps`.
- **Scaling workers:** `docker compose up -d --scale dp-worker-extract=3 --scale dp-worker-align=2`. Disjoint `WorkQueue` pull consumers and `KV dp_task_state` CAS fan-in prevent duplicate work.
- **3-Node NATS Cluster:** Use `compose.cluster.yaml` (`deploy/nats/cluster/nats-{1,2,3}.conf`) and set `Replicas: 3` in `ProvisionOptions`.
- **Object Storage (v2):** Implement `storage.Store` (Go) and `arimms_dp.io.store.Store` (Python) for S3/MinIO; all callers operate strictly through the interface.
