# AR-IMMS Data Contracts (L0–L4)

## 1. Storage Interface & Partition Layout

All persistence goes through the `Store` interface (`go/internal/storage/store.go`), backed by `LocalFS` in v1 (`DP_DATA_ROOT`, default `./data`) so S3/MinIO can be swapped in later without modifying upstream callers.

`experiment_id` values from `chaos-runner` contain `/` (e.g. `run-20261211T092210Z-7f3a/SCN-02/default/r0`). Partition paths **never** embed raw `/` from `experiment_id`; instead they use Hive-style key-value segments:

```text
run_id=<run_id>/scenario=<scenario_id>/variant=<variant>/repeat=<repeat_index>
```

### Layer Map

| Layer | Relative Path Pattern | Format | Mutability |
|---|---|---|---|
| **L0 Raw (Chaos)** | `raw/source=chaos/run_id=<R>/{run.json,ground-truth.jsonl,events.jsonl,_MANIFEST.json}` | Verbatim JSON/JSONL | Write-once |
| **L0 Raw (Prom)** | `raw/source=prometheus/run_id=<R>/scenario=<S>/variant=<V>/repeat=<N>/def=<metric_id>@<defhash8>/part-<startms>-<endms>.json.gz` | Gzipped PromQL API JSON | Write-once |
| **L0 Raw (Loki)** | `raw/source=loki/run_id=<R>/scenario=<S>/variant=<V>/repeat=<N>/def=<log_id>@<defhash8>/part-<startns>-<endns>.json.gz` | Gzipped Loki API JSON | Write-once |
| **L0 Raw (Tempo)** | `raw/source=tempo/run_id=<R>/scenario=<S>/variant=<V>/repeat=<N>/def=<trace_id>@<defhash8>/part-<idx>.json.gz` | Gzipped Tempo traces JSON | Write-once |
| **L1 Normalized** | `normalized/table=<T>/run_id=<R>/scenario=<S>/variant=<V>/repeat=<N>/part-<task_id>.parquet` | ZSTD Parquet (long format) | Rebuildable from L0 |
| **L2 Aligned** | `aligned/step=<step>/run_id=<R>/scenario=<S>/variant=<V>/repeat=<N>/{metrics,log_counts,span_red,availability}.parquet` | ZSTD Parquet | Rebuildable from L1 |
| **L3a Features** | `features/set=<name>-<hash8>/run_id=<R>/scenario=<S>/variant=<V>/repeat=<N>/features.parquet` | Wide Parquet | Immutable per version |
| **L3b Labels** | `labels/set=<name>-<hash8>/run_id=<R>/scenario=<S>/variant=<V>/repeat=<N>/{points_primary,points_secondary,experiments,rca_targets}.parquet` | Parquet | Immutable per version |
| **L4 Datasets** | `datasets/<dataset_id>/{manifest.json,splits.parquet}` | JSON + Parquet | Immutable |
| **Reports** | `evaluations/<eval_id>/{report.json,report.md,quality.json}` | JSON + Markdown | Immutable |

---

## 2. Atomic Writes & `_MANIFEST.json` Commit Marker

Every writer (Go and Python) follows the same commit protocol:
1. Write payload to `.<filename>.tmp-<rand16>` inside the target directory.
2. `fsync` file and close.
3. Atomically `rename` to `<filename>`.
4. After all data files in the partition directory are written, write `_MANIFEST.json` atomically **last**.
5. Readers MUST ignore any directory that lacks a valid `_MANIFEST.json`.

### `_MANIFEST.json` Fields

```json
{
  "schema_version": "1.0",
  "task_id": "24-char hex sha256 prefix",
  "stage": "normalize",
  "subtype": "metrics",
  "run_id": "run-fixture-01",
  "experiment_key": "run-fixture-01/SCN-01/container-throttle/r0",
  "inputs": [{ "path": "...", "sha256": "...", "size_bytes": 1234 }],
  "definition_hashes": { "bundle": "...", "leakage/default": "..." },
  "code_version": "0.1.0-dev",
  "row_counts": { "metrics": 420, "dropped_leakage": 12 },
  "outputs": [{ "path": "...", "sha256": "...", "size_bytes": 5678 }],
  "completed_at": "2026-12-12T00:00:00Z",
  "content_hash": "sha256 of canonical manifest excluding completed_at and content_hash"
}
```

---

## 3. Canonical JSON Hashing (Go & Python Parity)

To guarantee Go (`config.HashCanonical`) and Python (`arimms_dp`) compute identical hashes for any definition:
- Serialize as UTF-8 JSON with **sorted object keys** at every nesting level.
- Use **compact separators** (`,` and `:`, no extra whitespace).
- **Disable HTML escaping** (`SetEscapeHTML(false)` in Go; `ensure_ascii=False` in Python) so PromQL characters `<`, `>`, `&` stay literal.
- Compute lowercase hex `sha256(bytes)` (`short8` = first 8 hex chars).

---

## 4. L1 Normalized Table Contracts

Schemas live in `schemas/tables/*.json`. Schema evolution is **additive-only**, and every row carries `schema_version = "1.0"`.

- **`metrics`**: `ts_ms`, `run_id`, `experiment_key`, `entity_id`, `entity_kind`, `host`, `service`, `container`, `metric_id`, `value`, `source_series_hash`, `labels_json`, `schema_version`
- **`logs`**: `ts_ms`, `run_id`, `experiment_key`, `entity_id`, `service`, `host`, `severity`, `body`, `trace_id`, `span_id`, `attributes_json`, `schema_version`
- **`spans`**: `trace_id`, `span_id`, `parent_span_id`, `service`, `peer_service`, `name`, `kind`, `start_ts_ms`, `end_ts_ms`, `duration_ms`, `status_code`, `http_status`, `entity_id`, `attributes_json`, `schema_version`
- **`ground_truth`**: `run_id`, `experiment_key`, `scenario_id`, `variant`, `repeat_index`, `mode`, `seed`, `fault_type`, `status`, `requested_at_ms`, `injected_at_ms`, `effect_verified_at_ms`, `reverted_at_ms`, `baseline_start_ms`, `baseline_end_ms`, `fault_start_ms`, `fault_end_ms`, `recovery_start_ms`, `recovery_end_ms`, `root_cause_entity_id`, `affected_entity_ids_json`, `expected_symptoms_json`, `remediable_by_json`, `target_hosts_json`, `schema_version`
- **`fault_windows`**: `run_id`, `experiment_key`, `fault_id`, `fault_type`, `target_hosts_json`, `requested_at_ms`, `injected_at_ms`, `effect_verified_at_ms`, `reverted_at_ms`, `status`, `schema_version`
- **`gt_entities`**: `run_id`, `experiment_key`, `role` (`root_cause` | `affected`), `entity_id`, `kind`, `service`, `host`, `name`, `container_id`, `schema_version`
- **`events`**: `ts_ms`, `run_id`, `experiment_key`, `scenario_id`, `variant`, `event`, `fault_id`, `fault_type`, `detail`, `schema_version`
- **`topology_entities`**: `run_id`, `experiment_key`, `entity_id`, `kind`, `host`, `service`, `container`, `os`, `tags_json`, `source`, `schema_version`
- **`topology_edges`**: `run_id`, `experiment_key`, `src_entity_id`, `dst_entity_id`, `kind` (`runs_on` | `calls`), `weight`, `evidence`, `schema_version`

---

## 5. Cross-Phase Worker Invariants

1. **Drain3 Log Template IDs (Phase 2):** Template identifiers MUST be deterministic hashes of the normalized template pattern: `sha256(normalized_template_pattern)[:12]`. Auto-incrementing IDs (`T1`, `T2`, ...) are forbidden because they vary with log arrival order across experiments.
2. **Worker Heartbeats (Phase 1 & 2):** Both Go workers and Python workers running DuckDB/Drain3 MUST emit periodic `msg.InProgress()` heartbeats every `AckWait / 3` until task completion or failure.
3. **L0 Replay (`dp replay --from-stage normalize`):** Recomputes L1 (and downstream stages) exclusively from L0 `_MANIFEST.json` artifacts on disk using current definition hashes (including updated `LeakageDenylist`), performing **zero** network calls to upstream sources.

---

## 6. Telemetry L1 v1 (`telemetry/v1/metrics` & `telemetry/v1/logs`)

24/7 Telemetry Data Path (`NATS JetStream -> Go telemetry-sink -> Parquet Zstd on R2 -> DuckDB`):

- **Path Prefix & Partitioning (Clean Versioning):**
  - `telemetry/v1/metrics/dt=YYYY-MM-DD/part-<unix_ms>-<short_id>.parquet`
  - `telemetry/v1/logs/dt=YYYY-MM-DD/part-<unix_ms>-<short_id>.parquet`
  - Compacted daily files: `telemetry/v1/{metrics,logs}/dt=YYYY-MM-DD/compacted-<unix_ms>-<short_id>.parquet`
- **Daily Compaction (`src/storage/compaction.py`):**
  - Operates only on closed UTC partitions (`dt < today_utc`, unless `--allow-today` is explicitly passed) and snapshots exact input object keys so concurrent `part-*.parquet` writes are never touched.
  - Sorts rows by `(node_id, metric_name, event_time_utc)` for `metrics` and `(node_id, event_time_utc)` for `logs`, writes Zstd Parquet with `ROW_GROUP_SIZE 100000` using `union_by_name = true` (preserving additive schema evolution).
  - Enforces strict safety order: verify `output_rows == input_rows` locally -> upload `compacted-*.parquet` -> verify remote `HEAD Content-Length` matches local byte size -> delete ONLY the snapshotted source `input_files`.
  - Recommended R2 Lifecycle policy: expire `telemetry/v1/logs/` after **14–30 days**, `telemetry/v1/metrics/` after **30–60 days**, and keep `datasets/` / `golden/` with **no TTL**.
- **Strict Producer (`ingestion/normalize/`):**
  - Requires non-empty `ar_imms.node_id` (`node_id`) and positive `timeUnixNano` (`event_time_utc`). Invalid payloads are rejected to `dp.dlq.telemetry` (`consumer.ErrPermanent`).
  - Separates `event_time_utc` from `ingested_time_utc` (`TIMESTAMP(MICROS, UTC)`).
  - Preserves explicit `NULL` (`*float64`, `*string`) and stores dynamic OTel labels in `MAP<STRING, STRING>`.
  - Normalizes log `severity` to `DEBUG | INFO | WARN | ERROR | FATAL` or `NULL` (no `is_error` boolean).
- **Tolerant Consumer (`src/storage/duckdb_client.py`):**
  - Always reads with `read_parquet(..., union_by_name = true)`.
  - Never uses `SELECT *`; always projects explicit v1 columns.
