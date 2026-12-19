from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb

from storage.store import R2Config

# Explicit column projections (Tolerant Consumer: NEVER use SELECT *).
METRICS_V1_COLUMNS = (
    "schema_version",
    "event_time_utc",
    "ingested_time_utc",
    "node_id",
    "metric_name",
    "value",
    "unit",
    "attributes",
)

LOGS_V1_COLUMNS = (
    "schema_version",
    "event_time_utc",
    "ingested_time_utc",
    "node_id",
    "severity",
    "service_name",
    "body",
    "attributes",
)


def _date_range_utc(start_utc: datetime, end_utc: datetime) -> list[date]:
    s = start_utc.astimezone(timezone.utc).date()
    e = end_utc.astimezone(timezone.utc).date()
    if e < s:
        return []
    days: list[date] = []
    cur = s
    while cur <= e:
        days.append(cur)
        cur += timedelta(days=1)
    return days


class DuckDBReadOnlyClient:
    """Read-only Tolerant Consumer over Parquet partitions (LocalFS or Cloudflare R2)."""

    def __init__(
        self,
        data_root: Path | str | None = None,
        *,
        r2_config: R2Config | None = None,
    ) -> None:
        if data_root is None and r2_config is None:
            raise ValueError("Either data_root or r2_config must be provided")
        self.data_root = Path(data_root).resolve() if data_root is not None else None
        self.r2_config = r2_config

    def _open_connection(self) -> duckdb.DuckDBPyConnection:
        con = duckdb.connect(database=":memory:")
        con.execute("SET TimeZone='UTC'")
        con.execute("SET threads=2")
        if self.r2_config is not None:
            endpoint = self.r2_config.Endpoint if hasattr(self.r2_config, "Endpoint") else self.r2_config.endpoint
            endpoint_host = endpoint.replace("https://", "").replace("http://", "").rstrip("/")
            use_ssl = not endpoint.startswith("http://")
            con.execute("INSTALL httpfs; LOAD httpfs;")
            con.execute(
                """
                CREATE OR REPLACE SECRET r2_secret (
                    TYPE S3,
                    KEY_ID ?,
                    SECRET ?,
                    ENDPOINT ?,
                    URL_STYLE 'path',
                    REGION 'auto',
                    USE_SSL ?
                )
                """,
                [
                    self.r2_config.access_key_id,
                    self.r2_config.secret_access_key,
                    endpoint_host,
                    use_ssl,
                ],
            )
        return con

    def _partition_globs(self, signal: str, start_utc: datetime, end_utc: datetime) -> list[str]:
        dates = _date_range_utc(start_utc, end_utc)
        if not dates:
            return []
        if self.r2_config is not None:
            prefix = self.r2_config.prefix.strip("/")
            base = f"s3://{self.r2_config.bucket}"
            if prefix:
                base = f"{base}/{prefix}"
            return [f"{base}/telemetry/v1/{signal}/dt={d.isoformat()}/*.parquet" for d in dates]

        assert self.data_root is not None
        globs: list[str] = []
        for d in dates:
            part_dir = self.data_root / "telemetry" / "v1" / signal / f"dt={d.isoformat()}"
            if part_dir.is_dir() and any(part_dir.glob("*.parquet")):
                globs.append((part_dir / "*.parquet").as_posix())
        return globs

    def query(self, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
        con = self._open_connection()
        try:
            cur = con.execute(sql, params or [])
            cols = [desc[0] for desc in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
        finally:
            con.close()

    def query_metrics_v1(
        self,
        *,
        node_id: str,
        start_utc: datetime,
        end_utc: datetime,
        metric_names: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        globs = self._partition_globs("metrics", start_utc, end_utc)
        if not globs:
            return []

        cols_sql = ", ".join(METRICS_V1_COLUMNS)
        params: list[Any] = [globs, node_id, start_utc.astimezone(timezone.utc), end_utc.astimezone(timezone.utc)]
        sql = (
            f"SELECT {cols_sql} "
            "FROM read_parquet(?, union_by_name = true) "
            "WHERE node_id = ? AND event_time_utc >= ? AND event_time_utc <= ?"
        )
        if metric_names:
            placeholders = ", ".join(["?"] * len(metric_names))
            sql += f" AND metric_name IN ({placeholders})"
            params.extend(metric_names)
        sql += " ORDER BY event_time_utc ASC"
        return self.query(sql, params)

    def query_logs_v1(
        self,
        *,
        node_id: str,
        start_utc: datetime,
        end_utc: datetime,
        severities: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        globs = self._partition_globs("logs", start_utc, end_utc)
        if not globs:
            return []

        cols_sql = ", ".join(LOGS_V1_COLUMNS)
        params: list[Any] = [globs, node_id, start_utc.astimezone(timezone.utc), end_utc.astimezone(timezone.utc)]
        sql = (
            f"SELECT {cols_sql} "
            "FROM read_parquet(?, union_by_name = true) "
            "WHERE node_id = ? AND event_time_utc >= ? AND event_time_utc <= ?"
        )
        if severities:
            placeholders = ", ".join(["?"] * len(severities))
            sql += f" AND severity IN ({placeholders})"
            params.extend(severities)
        sql += " ORDER BY event_time_utc ASC"
        return self.query(sql, params)
