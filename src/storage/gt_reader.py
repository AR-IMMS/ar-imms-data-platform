from __future__ import annotations

import pyarrow as pa

from storage.layout import ExperimentKey, normalized_dir
from storage.manifest import is_committed
from storage.parquet_io import read_parquet_table
from storage.store import NotFoundError, Store


class GroundTruthReader:
    """Isolated reader for Offline Eval (labels & quality gates) only.

    Forbidden from being imported by arimms_dp, knowledge, or ai_runtime (enforced by import-linter).
    """

    def __init__(self, store: Store) -> None:
        self._store = store

    def _read_table(self, table: str, exp: ExperimentKey) -> pa.Table:
        chaos_dir = normalized_dir("chaos", exp)
        _, ok = is_committed(self._store, chaos_dir)
        if not ok:
            raise NotFoundError(f"normalized chaos not committed in {chaos_dir}")
        tdir = normalized_dir(table, exp)
        files = [f for f in self._store.list_files(tdir) if f.endswith(".parquet")]
        if not files:
            raise NotFoundError(f"no parquet files in {tdir}")
        tables = [read_parquet_table(self._store, f) for f in files]
        return pa.concat_tables(tables) if len(tables) > 1 else tables[0]

    def read_ground_truth(self, exp: ExperimentKey) -> pa.Table:
        return self._read_table("ground_truth", exp)

    def read_fault_windows(self, exp: ExperimentKey) -> pa.Table:
        return self._read_table("fault_windows", exp)

    def read_gt_entities(self, exp: ExperimentKey) -> pa.Table:
        return self._read_table("gt_entities", exp)

    def read_topology_entities(self, exp: ExperimentKey) -> pa.Table:
        return self._read_table("topology_entities", exp)
