from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

import numpy as np

from arimms_dp.io.layout import dataset_dir
from arimms_dp.io.parquet_io import open_duckdb, read_parquet_table
from arimms_dp.io.store import LocalFSStore, Store

_JOIN_AND_META_COLS = {
    "ts_ms",
    "run_id",
    "experiment_key",
    "entity_id",
    "entity_kind",
    "schema_version",
    "y_anomaly",
    "y_entity_root_cause",
    "y_entity_affected",
    "split_eligibility",
}


@dataclass
class DatasetSplitFrame:
    X: np.ndarray
    feature_cols: list[str]
    y_anomaly: np.ndarray
    y_root_cause: np.ndarray
    y_affected: np.ndarray
    meta: list[dict[str, Any]]
    experiments: list[dict[str, Any]]


def load_dataset_manifest(store: Store, dataset_id: str) -> dict[str, Any]:
    raw = store.read_bytes(f"{dataset_dir(dataset_id)}/manifest.json")
    return json.loads(raw.decode("utf-8"))


def load_splits_table(store: Store, dataset_id: str) -> list[dict[str, Any]]:
    return read_parquet_table(store, f"{dataset_dir(dataset_id)}/splits.parquet").to_pylist()


def load_split_frame(
    store: Store,
    dataset_id: str,
    splits: tuple[str, ...] = ("test",),
    label_window: str = "primary",
) -> DatasetSplitFrame:
    """Join L3a features and L3b labels strictly via the L4 dataset manifest on (experiment_key, entity_id, ts_ms).

    Drops all join keys and label/GT columns before returning X.
    """
    if not isinstance(store, LocalFSStore):
        raise TypeError("load_split_frame requires LocalFSStore")
    if label_window not in {"primary", "secondary"}:
        raise ValueError(f"unsupported label_window {label_window!r}")

    all_exps = load_splits_table(store, dataset_id)
    chosen = [e for e in all_exps if e["split"] in splits]
    if not chosen:
        return DatasetSplitFrame(
            X=np.empty((0, 0), dtype=np.float64),
            feature_cols=[],
            y_anomaly=np.empty((0,), dtype=np.int8),
            y_root_cause=np.empty((0,), dtype=np.int8),
            y_affected=np.empty((0,), dtype=np.int8),
            meta=[],
            experiments=[],
        )

    label_col_key = "labels_primary_path" if label_window == "primary" else "labels_secondary_path"

    # Discover entity OS map from topology_entities for slicing
    entity_os_map: dict[tuple[str, str], str] = {}
    for exp_rec in chosen:
        te_tbl = read_parquet_table(store, exp_rec["topology_entities_path"])
        for eid, os_name in zip(te_tbl.column("entity_id").to_pylist(), te_tbl.column("os").to_pylist()):
            entity_os_map[(exp_rec["experiment_key"], str(eid))] = str(os_name or "")

    con = open_duckdb()
    try:
        feature_cols: list[str] | None = None
        all_rows: list[dict[str, Any]] = []

        for exp_rec in chosen:
            f_abs = (store.root_abs / exp_rec["features_path"]).as_posix()
            l_abs = (store.root_abs / exp_rec[label_col_key]).as_posix()

            # Inspect feature columns on first experiment (hive_partitioning=false avoids path-derived scenario/variant/repeat cols)
            if feature_cols is None:
                f_schema = con.execute("SELECT * FROM read_parquet(?, hive_partitioning=false) LIMIT 0", [f_abs]).description
                feature_cols = sorted(
                    col[0] for col in f_schema if col[0] not in _JOIN_AND_META_COLS
                )

            feat_select = ", ".join(f'f."{c}"' for c in feature_cols)
            q = (
                f"SELECT f.ts_ms, f.experiment_key, f.entity_id, f.entity_kind, "
                f"l.y_anomaly, l.y_entity_root_cause, l.y_entity_affected, l.split_eligibility, "
                f"{feat_select} "
                f"FROM read_parquet(?, hive_partitioning=false) AS f "
                f"INNER JOIN read_parquet(?, hive_partitioning=false) AS l "
                f"ON f.experiment_key = l.experiment_key "
                f"AND f.entity_id = l.entity_id "
                f"AND f.ts_ms = l.ts_ms "
                f"ORDER BY f.experiment_key, f.ts_ms, f.entity_id"
            )
            cur = con.execute(q, [f_abs, l_abs])
            cols_out = [d[0] for d in cur.description]
            for tup in cur.fetchall():
                row_d = dict(zip(cols_out, tup))
                row_d["split"] = exp_rec["split"]
                row_d["scenario_id"] = exp_rec["scenario_id"]
                row_d["fault_type"] = exp_rec["fault_type"]
                row_d["is_cascading"] = exp_rec["is_cascading"]
                row_d["is_multi_host"] = exp_rec["is_multi_host"]
                row_d["os"] = entity_os_map.get((exp_rec["experiment_key"], str(row_d["entity_id"])), "")
                all_rows.append(row_d)
    finally:
        con.close()

    feature_cols = feature_cols or []
    n_rows = len(all_rows)
    n_cols = len(feature_cols)
    X = np.full((n_rows, n_cols), np.nan, dtype=np.float64)
    y_anom = np.zeros(n_rows, dtype=np.int8)
    y_rc = np.zeros(n_rows, dtype=np.int8)
    y_aff = np.zeros(n_rows, dtype=np.int8)
    meta: list[dict[str, Any]] = []

    for i, r in enumerate(all_rows):
        y_anom[i] = int(r["y_anomaly"])
        y_rc[i] = int(r["y_entity_root_cause"])
        y_aff[i] = int(r["y_entity_affected"])
        for j, c in enumerate(feature_cols):
            v = r[c]
            X[i, j] = float(v) if v is not None else np.nan
        meta.append({
            "ts_ms": int(r["ts_ms"]),
            "experiment_key": str(r["experiment_key"]),
            "entity_id": str(r["entity_id"]),
            "entity_kind": str(r["entity_kind"]),
            "split": str(r["split"]),
            "split_eligibility": str(r["split_eligibility"]),
            "scenario_id": str(r["scenario_id"]),
            "fault_type": str(r["fault_type"]),
            "is_cascading": bool(r["is_cascading"]),
            "is_multi_host": bool(r["is_multi_host"]),
            "os": str(r["os"]),
        })

    return DatasetSplitFrame(
        X=X,
        feature_cols=feature_cols,
        y_anomaly=y_anom,
        y_root_cause=y_rc,
        y_affected=y_aff,
        meta=meta,
        experiments=chosen,
    )
