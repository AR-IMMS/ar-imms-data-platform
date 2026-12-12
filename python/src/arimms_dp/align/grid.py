from __future__ import annotations

from arimms_dp.io.layout import ExperimentKey, normalized_dir
from arimms_dp.io.parquet_io import open_duckdb
from arimms_dp.io.store import LocalFSStore, Store


def snap_grid(start_ms: int, end_ms: int, step_ms: int) -> list[int]:
    """Return sorted UTC bucket timestamps [start_b, start_b + step, ...] covering [start_ms, end_ms]."""
    if step_ms <= 0:
        raise ValueError(f"step_ms must be positive, got {step_ms}")
    start_b = (int(start_ms) // step_ms) * step_ms
    end_b = (int(end_ms) // step_ms) * step_ms
    if end_b < start_b:
        end_b = start_b
    return list(range(start_b, end_b + 1, step_ms))


def derive_grid_from_l1_telemetry(
    store: Store,
    exp: ExperimentKey,
    step_ms: int,
    window_start_ms: int | None = None,
    window_end_ms: int | None = None,
) -> list[int]:
    """Compute the alignment grid from explicit window bounds or L1 telemetry min/max timestamps.

    Never reads ground_truth or labels.
    """
    if window_start_ms is not None and window_end_ms is not None:
        # Snap window bounds: start floor, end exclusive-or-inclusive floor
        start_b = (int(window_start_ms) // step_ms) * step_ms
        end_adj = int(window_end_ms) - 1 if int(window_end_ms) > int(window_start_ms) else int(window_end_ms)
        end_b = (end_adj // step_ms) * step_ms
        return snap_grid(start_b, end_b, step_ms)

    if not isinstance(store, LocalFSStore):
        raise TypeError("derive_grid_from_l1_telemetry requires LocalFSStore")

    mins: list[int] = []
    maxs: list[int] = []
    con = open_duckdb()
    try:
        for table, col in [("metrics", "ts_ms"), ("logs", "ts_ms"), ("spans", "start_ts_ms")]:
            tdir = normalized_dir(table, exp)
            files = [f for f in store.list_files(tdir) if f.endswith(".parquet")]
            if not files:
                continue
            paths = [(store.root_abs / f).as_posix() for f in files]
            row = con.execute(
                f"SELECT MIN({col}), MAX({col}) FROM read_parquet(?, union_by_name=true)",
                [paths],
            ).fetchone()
            if row and row[0] is not None and row[1] is not None:
                mins.append(int(row[0]))
                maxs.append(int(row[1]))
    finally:
        con.close()

    if not mins:
        return []
    return snap_grid(min(mins), max(maxs), step_ms)
