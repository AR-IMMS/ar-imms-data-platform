"""PyArrow Parquet schemas for immutable IncidentSnapshotV1 telemetry artifacts.

All snapshot reads/writes use PyArrow directly (never DuckDB) so the online
hot path stays lightweight and strictly separated from cold analytics.
"""

from __future__ import annotations

from io import BytesIO
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

METRICS_SNAPSHOT_SCHEMA = pa.schema([
    ("ts_ms", pa.int64()),
    ("asset_ref", pa.string()),
    ("node_id", pa.string()),
    ("metric_name", pa.string()),
    ("value", pa.float64()),
    ("labels_json", pa.string()),
])

LOGS_SNAPSHOT_SCHEMA = pa.schema([
    ("ts_ms", pa.int64()),
    ("asset_ref", pa.string()),
    ("node_id", pa.string()),
    ("service", pa.string()),
    ("severity", pa.string()),
    ("body", pa.string()),
    ("trace_id", pa.string()),
])

TRACES_SNAPSHOT_SCHEMA = pa.schema([
    ("trace_id", pa.string()),
    ("asset_ref", pa.string()),
    ("service", pa.string()),
    ("start_ts_ms", pa.int64()),
    ("duration_ms", pa.float64()),
    ("status_code", pa.string()),
    ("http_status", pa.int32()),
    ("span_id", pa.string()),
    ("parent_span_id", pa.string()),
    ("self_duration_ms", pa.float64()),
])


def encode_parquet_bytes(rows: list[dict[str, Any]], schema: pa.Schema) -> bytes:
    """Serialize row dictionaries to Zstd-compressed Parquet bytes in memory.

    Args:
        rows: Row dictionaries conforming to ``schema``.
        schema: Explicit PyArrow schema.

    Returns:
        Zstd-compressed Parquet file payload.
    """
    table = pa.Table.from_pylist(rows, schema=schema)
    buf = BytesIO()
    pq.write_table(table, buf, compression="zstd")
    return buf.getvalue()


def decode_parquet_bytes(data: bytes) -> list[dict[str, Any]]:
    """Deserialize Parquet bytes into a list of Python row dictionaries.

    Args:
        data: Raw Parquet file bytes.

    Returns:
        List of row dictionaries preserving explicit column names.
    """
    table = pq.read_table(BytesIO(data))
    return table.to_pylist()
