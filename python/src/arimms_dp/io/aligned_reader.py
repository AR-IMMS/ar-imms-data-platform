from __future__ import annotations

import pyarrow as pa

from arimms_dp.io.layout import ExperimentKey, aligned_dir
from arimms_dp.io.manifest import ENRICH_MANIFEST_FILENAME, is_committed
from arimms_dp.io.parquet_io import read_parquet_table
from arimms_dp.io.store import NotFoundError, Store


class AlignedReader:
    """Read-only isolation boundary for the Feature Engine.

    Exposes ONLY L2 aligned tables under ``aligned/step=<step>/<exp>/``.
    Provides zero access to ground_truth, fault_windows, events, or labels.
    """

    def __init__(self, store: Store, step: str = "15s") -> None:
        self._store = store
        self._step = step

    @property
    def step(self) -> str:
        return self._step

    def _dir(self, exp: ExperimentKey) -> str:
        return aligned_dir(self._step, exp)

    def read_metrics(self, exp: ExperimentKey) -> pa.Table:
        d = self._dir(exp)
        _, ok = is_committed(self._store, d)
        if not ok:
            raise NotFoundError(f"aligned metrics not committed in {d}")
        return read_parquet_table(self._store, f"{d}/metrics.parquet")

    def read_span_red(self, exp: ExperimentKey) -> pa.Table:
        d = self._dir(exp)
        _, ok = is_committed(self._store, d)
        if not ok:
            raise NotFoundError(f"aligned span_red not committed in {d}")
        return read_parquet_table(self._store, f"{d}/span_red.parquet")

    def read_availability(self, exp: ExperimentKey) -> pa.Table:
        d = self._dir(exp)
        _, ok = is_committed(self._store, d)
        if not ok:
            raise NotFoundError(f"aligned availability not committed in {d}")
        return read_parquet_table(self._store, f"{d}/availability.parquet")

    def read_log_counts(self, exp: ExperimentKey) -> pa.Table:
        d = self._dir(exp)
        _, ok = is_committed(self._store, d, filename=ENRICH_MANIFEST_FILENAME)
        if not ok:
            raise NotFoundError(f"enriched log_counts not committed in {d}")
        return read_parquet_table(self._store, f"{d}/log_counts.parquet")

    def read_topology_entities(self, exp: ExperimentKey) -> pa.Table:
        d = self._dir(exp)
        _, ok = is_committed(self._store, d, filename=ENRICH_MANIFEST_FILENAME)
        if not ok:
            raise NotFoundError(f"enriched topology_entities not committed in {d}")
        return read_parquet_table(self._store, f"{d}/topology_entities.parquet")

    def read_topology_edges(self, exp: ExperimentKey) -> pa.Table:
        d = self._dir(exp)
        _, ok = is_committed(self._store, d, filename=ENRICH_MANIFEST_FILENAME)
        if not ok:
            raise NotFoundError(f"enriched topology_edges not committed in {d}")
        return read_parquet_table(self._store, f"{d}/topology_edges.parquet")
