from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import sys
import tempfile
import time
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Literal, Sequence

import duckdb

from storage.store import LocalFSStore, R2Config, R2Store, Store

Signal = Literal["metrics", "logs"]

_VALID_SIGNALS: tuple[Signal, ...] = ("metrics", "logs")
_DATE_DIR_RE = re.compile(r"^dt=(\d{4}-\d{2}-\d{2})$")
_COMPACTED_PREFIX = "compacted-"


class CompactionError(RuntimeError):
    """Raised when Parquet compaction fails verification or safety checks."""


@dataclass(frozen=True)
class CompactionResult:
    signal: str
    dt: str
    input_files: tuple[str, ...]
    input_bytes: int
    input_rows: int
    output_file: str | None
    output_bytes: int
    output_rows: int
    deleted_inputs: int
    skipped: bool
    skip_reason: str | None
    elapsed_seconds: float

    @property
    def saved_bytes(self) -> int:
        if self.skipped or self.output_file is None:
            return 0
        return self.input_bytes - self.output_bytes

    @property
    def saved_pct(self) -> float:
        if self.skipped or self.output_file is None or self.input_bytes <= 0:
            return 0.0
        return (self.saved_bytes / self.input_bytes) * 100.0

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["input_files"] = list(self.input_files)
        d["saved_bytes"] = self.saved_bytes
        d["saved_pct"] = round(self.saved_pct, 2)
        return d


def _validate_signal(signal: str) -> Signal:
    if signal not in _VALID_SIGNALS:
        raise ValueError(f"unsupported signal {signal!r}; expected one of {_VALID_SIGNALS}")
    return signal  # type: ignore[return-value]


def _parse_iso_date(raw: str) -> date:
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", raw):
        raise ValueError(f"invalid date format {raw!r}; expected YYYY-MM-DD")
    return date.fromisoformat(raw)


def _compacted_rel_path(signal: Signal, dt: str, now_utc: datetime | None = None) -> str:
    ts_ms = int((now_utc or datetime.now(timezone.utc)).timestamp() * 1000)
    short_id = secrets.token_hex(4)
    return f"telemetry/v1/{signal}/dt={dt}/{_COMPACTED_PREFIX}{ts_ms}-{short_id}.parquet"


def _order_by_sql(signal: Signal) -> str:
    if signal == "metrics":
        return "node_id, metric_name, event_time_utc"
    return "node_id, event_time_utc"


def _open_duckdb_for_store(store: Store) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(database=":memory:")
    con.execute("SET TimeZone='UTC'")
    con.execute("SET threads=2")
    if isinstance(store, R2Store):
        endpoint = store.cfg.endpoint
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
                store.cfg.access_key_id,
                store.cfg.secret_access_key,
                endpoint_host,
                use_ssl,
            ],
        )
    elif not isinstance(store, LocalFSStore):
        con.close()
        raise TypeError(f"unsupported store type for DuckDB compaction: {type(store).__name__}")
    return con


def _duckdb_input_uri(store: Store, rel_path: str) -> str:
    if isinstance(store, LocalFSStore):
        return store.resolve(rel_path).as_posix()
    if isinstance(store, R2Store):
        return store.s3_uri(rel_path)
    raise TypeError(f"unsupported store type for DuckDB compaction: {type(store).__name__}")


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_list_literal(paths: Sequence[str]) -> str:
    return "[" + ", ".join(_sql_quote(p) for p in paths) + "]"


def discover_partition_dates(store: Store, *, signal: Signal) -> list[str]:
    sig = _validate_signal(signal)
    prefix = f"telemetry/v1/{sig}/"
    dates: set[str] = set()
    for obj in store.list_objects(prefix):
        if not obj.path.endswith(".parquet"):
            continue
        if not obj.path.startswith(prefix):
            continue
        rest = obj.path[len(prefix):]
        parts = rest.split("/")
        if len(parts) != 2:
            continue
        m = _DATE_DIR_RE.match(parts[0])
        if not m:
            continue
        dt_str = m.group(1)
        try:
            _parse_iso_date(dt_str)
        except ValueError:
            continue
        dates.add(dt_str)
    return sorted(dates)


def compact_partition(
    store: Store,
    *,
    signal: Signal,
    dt: str,
    dry_run: bool = False,
    min_files: int = 2,
    force: bool = False,
) -> CompactionResult:
    t0 = time.perf_counter()
    sig = _validate_signal(signal)
    _parse_iso_date(dt)
    if min_files < 1:
        raise ValueError("min_files must be >= 1")

    part_prefix = f"telemetry/v1/{sig}/dt={dt}/"
    snapshot = [
        obj
        for obj in store.list_objects(part_prefix)
        if obj.path.startswith(part_prefix)
        and "/" not in obj.path[len(part_prefix):]
        and obj.path.endswith(".parquet")
    ]
    input_files = tuple(obj.path for obj in snapshot)
    input_bytes = sum(obj.size_bytes for obj in snapshot)

    def _skipped(reason: str) -> CompactionResult:
        return CompactionResult(
            signal=sig,
            dt=dt,
            input_files=input_files,
            input_bytes=input_bytes,
            input_rows=0,
            output_file=None,
            output_bytes=0,
            output_rows=0,
            deleted_inputs=0,
            skipped=True,
            skip_reason=reason,
            elapsed_seconds=round(time.perf_counter() - t0, 3),
        )

    if not snapshot:
        return _skipped("no_files")

    if len(snapshot) == 1 and not force:
        fname = snapshot[0].path.rsplit("/", 1)[-1]
        if fname.startswith(_COMPACTED_PREFIX):
            return _skipped("already_compacted")

    if len(snapshot) < min_files and not force:
        return _skipped("below_min_files")

    if dry_run:
        return _skipped("dry_run")

    input_uris = [_duckdb_input_uri(store, rel) for rel in input_files]
    inputs_sql = _sql_list_literal(input_uris)
    order_sql = _order_by_sql(sig)

    con = _open_duckdb_for_store(store)
    try:
        input_rows = int(
            con.execute(f"SELECT COUNT(*) FROM read_parquet({inputs_sql}, union_by_name = true)").fetchone()[0]  # type: ignore[index]
        )
        with tempfile.TemporaryDirectory(prefix="arimms-compact-") as tmp_dir:
            tmp_out = Path(tmp_dir) / "compacted.parquet"
            tmp_out_sql = _sql_quote(tmp_out.as_posix())
            con.execute(
                f"COPY ("
                f"SELECT * FROM read_parquet({inputs_sql}, union_by_name = true) "
                f"ORDER BY {order_sql}"
                f") TO {tmp_out_sql} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)"
            )
            output_rows = int(
                con.execute(f"SELECT COUNT(*) FROM read_parquet({tmp_out_sql})").fetchone()[0]  # type: ignore[index]
            )
            if output_rows != input_rows:
                raise CompactionError(
                    f"row count mismatch for {sig}/dt={dt}: input={input_rows} output={output_rows}; aborting upload"
                )

            output_rel = _compacted_rel_path(sig, dt)
            ref = store.write_file_atomic(output_rel, tmp_out)
            output_bytes = tmp_out.stat().st_size

            remote_size = store.head_size(output_rel)
            if remote_size is None or remote_size != output_bytes or remote_size <= 0:
                raise CompactionError(
                    f"upload verification failed for {output_rel}: "
                    f"expected={output_bytes} observed={remote_size}; source files preserved"
                )
    finally:
        con.close()

    deleted = 0
    for rel in input_files:
        store.delete(rel)
        deleted += 1

    return CompactionResult(
        signal=sig,
        dt=dt,
        input_files=input_files,
        input_bytes=input_bytes,
        input_rows=input_rows,
        output_file=ref.path,
        output_bytes=ref.size_bytes,
        output_rows=output_rows,
        deleted_inputs=deleted,
        skipped=False,
        skip_reason=None,
        elapsed_seconds=round(time.perf_counter() - t0, 3),
    )


def compact_telemetry(
    store: Store,
    *,
    signals: Sequence[Signal] = _VALID_SIGNALS,
    dates: Sequence[str] | None = None,
    before_date: str | None = None,
    allow_today: bool = False,
    dry_run: bool = False,
    min_files: int = 2,
    force: bool = False,
    today_utc: date | None = None,
) -> list[CompactionResult]:
    today = today_utc or datetime.now(timezone.utc).date()
    cutoff = _parse_iso_date(before_date) if before_date else None
    validated_signals = [_validate_signal(s) for s in signals]

    explicit_dates: list[str] | None = None
    if dates is not None:
        explicit_dates = sorted({d for d in dates})
        for d_str in explicit_dates:
            parsed = _parse_iso_date(d_str)
            if parsed >= today and not allow_today:
                raise ValueError(
                    f"refusing to compact open/future partition dt={d_str} (today_utc={today.isoformat()}); "
                    f"pass --allow-today to override"
                )

    results: list[CompactionResult] = []
    for sig in validated_signals:
        if explicit_dates is not None:
            target_dates = explicit_dates
        else:
            discovered = discover_partition_dates(store, signal=sig)
            target_dates = [
                d_str
                for d_str in discovered
                if (allow_today or _parse_iso_date(d_str) < today)
                and (cutoff is None or _parse_iso_date(d_str) <= cutoff)
            ]

        for d_str in target_dates:
            results.append(
                compact_partition(
                    store,
                    signal=sig,
                    dt=d_str,
                    dry_run=dry_run,
                    min_files=min_files,
                    force=force,
                )
            )
    return results


def _env_first(*keys: str, default: str = "") -> str:
    for key in keys:
        val = os.getenv(key)
        if val:
            return val
    return default


def _build_store_from_args(args: argparse.Namespace) -> Store:
    if args.mode == "local":
        return LocalFSStore(args.data_root)
    cfg = R2Config(
        endpoint=_env_first("R2_ENDPOINT", "TELEMETRY_R2_ENDPOINT"),
        bucket=_env_first("R2_BUCKET", "TELEMETRY_R2_BUCKET"),
        access_key_id=_env_first("R2_ACCESS_KEY_ID", "TELEMETRY_R2_ACCESS_KEY_ID"),
        secret_access_key=_env_first("R2_SECRET_ACCESS_KEY", "TELEMETRY_R2_SECRET_ACCESS_KEY"),
        prefix=_env_first("R2_PREFIX", "TELEMETRY_R2_PREFIX", default=""),
    )
    return R2Store(cfg)


def _format_mb(num_bytes: int) -> str:
    return f"{num_bytes / (1024 * 1024):.2f} MB"


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Daily DuckDB Parquet compaction for telemetry/v1/{metrics,logs}")
    p.add_argument("--mode", choices=("local", "r2"), default="local", help="Storage backend")
    p.add_argument(
        "--data-root",
        default=os.getenv("DP_DATA_ROOT", ".local-data"),
        help="LocalFS root directory (--mode local)",
    )
    p.add_argument(
        "--signals",
        default="metrics,logs",
        help="Comma-separated signals to compact (metrics,logs)",
    )
    p.add_argument(
        "--date",
        dest="dates",
        action="append",
        default=None,
        help="Specific UTC partition date YYYY-MM-DD (repeatable)",
    )
    p.add_argument("--before-date", default=None, help="Only compact partitions with dt <= YYYY-MM-DD")
    p.add_argument("--allow-today", action="store_true", help="Allow compacting today's open UTC partition")
    p.add_argument("--min-files", type=int, default=2, help="Minimum Parquet files required before compacting")
    p.add_argument("--force", action="store_true", help="Compact even if already compacted or below min-files")
    p.add_argument("--dry-run", action="store_true", help="List candidate partitions without writing or deleting")
    p.add_argument("--json", action="store_true", help="Emit JSON summary to stdout")
    return p.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    signals = [_validate_signal(s.strip()) for s in args.signals.split(",") if s.strip()]
    if not signals:
        print("error: --signals must include at least one of metrics,logs", file=sys.stderr)
        return 2

    store = _build_store_from_args(args)
    results = compact_telemetry(
        store,
        signals=signals,
        dates=args.dates,
        before_date=args.before_date,
        allow_today=args.allow_today,
        dry_run=args.dry_run,
        min_files=args.min_files,
        force=args.force,
    )

    if args.json:
        print(json.dumps([r.to_dict() for r in results], indent=2))
        return 0

    if not results:
        print("No closed telemetry partitions found.")
        return 0

    for r in results:
        if r.skipped:
            print(
                f"[SKIP:{r.skip_reason}] {r.signal}/dt={r.dt} "
                f"files={len(r.input_files)} size={_format_mb(r.input_bytes)}"
            )
        else:
            print(
                f"[OK] {r.signal}/dt={r.dt} "
                f"files={len(r.input_files)}->1 rows={r.input_rows} "
                f"size={_format_mb(r.input_bytes)}->{_format_mb(r.output_bytes)} "
                f"saved={r.saved_pct:.1f}% deleted={r.deleted_inputs} "
                f"time={r.elapsed_seconds:.2f}s out={r.output_file}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
