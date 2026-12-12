from __future__ import annotations

import io
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from arimms_dp.io.store import ArtifactRef, Store


def write_parquet_atomic(store: Store, rel_path: str, table: pa.Table) -> ArtifactRef:
    """Write a PyArrow table deterministically with ZSTD compression via store.write_atomic."""
    # Strip any schema-level metadata that might differ across runs.
    clean_table = table.replace_schema_metadata(None)
    buf = io.BytesIO()
    pq.write_table(
        clean_table,
        buf,
        compression="zstd",
        compression_level=3,
        use_dictionary=True,
        write_statistics=True,
    )
    data = buf.getvalue()
    sha = store.write_atomic(rel_path, data)
    return ArtifactRef(path=rel_path, sha256=sha, size_bytes=len(data))


def read_parquet_table(store: Store, rel_path: str) -> pa.Table:
    data = store.read_bytes(rel_path)
    return pq.read_table(io.BytesIO(data))


def open_duckdb() -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB session pinned to UTC and deterministic thread behavior."""
    con = duckdb.connect(database=":memory:")
    con.execute("SET TimeZone='UTC'")
    con.execute("SET threads=1")
    return con


def parquet_glob_sql(root_abs: Path, pattern: str) -> str:
    return (root_abs / pattern).as_posix()
