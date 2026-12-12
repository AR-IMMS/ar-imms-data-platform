from __future__ import annotations

import hashlib
import json
import random
from datetime import datetime, timezone
from typing import Any

import pyarrow as pa

from arimms_dp.config import Bundle, hash_canonical
from arimms_dp.io.layout import (
    ExperimentKey,
    aligned_dir,
    dataset_dir,
    features_dir,
    labels_dir,
)
from arimms_dp.io.manifest import ENRICH_MANIFEST_FILENAME, is_committed
from arimms_dp.io.parquet_io import read_parquet_table, write_parquet_atomic
from arimms_dp.io.store import Store
from arimms_dp.quality.gates import discover_run_experiments

SCHEMA_VERSION = "1.0"

_SPLITS_SCHEMA = pa.schema([
    ("experiment_key", pa.string()),
    ("run_id", pa.string()),
    ("scenario_id", pa.string()),
    ("variant", pa.string()),
    ("repeat_index", pa.int32()),
    ("split", pa.string()),
    ("split_eligibility", pa.string()),
    ("fault_type", pa.string()),
    ("is_cascading", pa.bool_()),
    ("is_multi_host", pa.bool_()),
    ("onset_delay_ms", pa.int64()),
    ("injected_at_ms", pa.int64()),
    ("effect_verified_at_ms", pa.int64()),
    ("reverted_at_ms", pa.int64()),
    ("features_path", pa.string()),
    ("features_sha256", pa.string()),
    ("labels_primary_path", pa.string()),
    ("labels_secondary_path", pa.string()),
    ("rca_targets_path", pa.string()),
    ("topology_entities_path", pa.string()),
    ("topology_edges_path", pa.string()),
    ("schema_version", pa.string()),
])


def build_dataset(
    store: Store,
    bundle: Bundle,
    dataset_id: str,
    run_ids: list[str],
    step: str = "15s",
    feature_set_id: str = "base",
    label_set_id: str = "fault-window",
    split_strategy: str = "grouped_experiment",
    seed: int = 42,
    train_ratio: float = 0.5,
    val_ratio: float = 0.0,
    code_version: str = "0.1.0",
) -> dict[str, Any]:
    """Assemble an immutable L4 dataset manifest + grouped split index joining L3a features and L3b labels."""
    if not run_ids:
        raise ValueError("at least one run_id is required")
    if feature_set_id not in bundle.features:
        raise KeyError(f"unknown FeatureSet {feature_set_id!r}")
    if label_set_id not in bundle.labels:
        raise KeyError(f"unknown LabelSet {label_set_id!r}")

    fs_key = f"FeatureSet/{feature_set_id}"
    ls_key = f"LabelSet/{label_set_id}"
    fs_s8 = bundle.short8[fs_key]
    ls_s8 = bundle.short8[ls_key]

    exps: list[ExperimentKey] = []
    for rid in sorted(set(run_ids)):
        exps.extend(discover_run_experiments(store, rid))
    if not exps:
        raise ValueError(f"no experiments found across run_ids={run_ids}")

    eligible_records: list[dict[str, Any]] = []
    unverified_records: list[dict[str, Any]] = []
    excluded_count = 0

    for exp in exps:
        f_dir = features_dir(feature_set_id, fs_s8, exp)
        l_dir = labels_dir(label_set_id, ls_s8, exp)
        a_dir = aligned_dir(step, exp)

        _, f_ok = is_committed(store, f_dir)
        m_lbl, l_ok = is_committed(store, l_dir)
        _, e_ok = is_committed(store, a_dir, filename=ENRICH_MANIFEST_FILENAME)
        if not (f_ok and l_ok and e_ok and m_lbl is not None):
            continue

        if not m_lbl.outputs:
            # Excluded status (e.g. aborted / contaminated) has empty outputs in L3b manifest.
            excluded_count += 1
            continue

        exp_meta = read_parquet_table(store, f"{l_dir}/experiments.parquet").to_pylist()[0]
        f_path = f"{f_dir}/features.parquet"
        f_sha = hashlib.sha256(store.read_bytes(f_path)).hexdigest()

        rec = {
            "experiment_key": str(exp),
            "run_id": exp.run_id,
            "scenario_id": str(exp_meta["scenario_id"]),
            "variant": str(exp_meta["variant"]),
            "repeat_index": int(exp_meta["repeat_index"]),
            "split": "",
            "split_eligibility": str(exp_meta["split_eligibility"]),
            "fault_type": str(exp_meta["fault_type"]),
            "is_cascading": bool(exp_meta["is_cascading"]),
            "is_multi_host": bool(exp_meta["is_multi_host"]),
            "onset_delay_ms": int(exp_meta["onset_delay_ms"]),
            "injected_at_ms": int(exp_meta["injected_at_ms"]),
            "effect_verified_at_ms": int(exp_meta["effect_verified_at_ms"]),
            "reverted_at_ms": int(exp_meta["reverted_at_ms"]),
            "features_path": f_path,
            "features_sha256": f_sha,
            "labels_primary_path": f"{l_dir}/points_primary.parquet",
            "labels_secondary_path": f"{l_dir}/points_secondary.parquet",
            "rca_targets_path": f"{l_dir}/rca_targets.parquet",
            "topology_entities_path": f"{a_dir}/topology_entities.parquet",
            "topology_edges_path": f"{a_dir}/topology_edges.parquet",
            "schema_version": SCHEMA_VERSION,
        }

        if rec["split_eligibility"] == "eval_only_unverified":
            rec["split"] = "eval_unverified"
            unverified_records.append(rec)
        elif rec["split_eligibility"] == "train_eval":
            eligible_records.append(rec)

    if not eligible_records:
        raise ValueError("no train_eval experiments available for dataset")

    _assign_grouped_splits(
        eligible_records,
        split_strategy=split_strategy,
        seed=seed,
        train_ratio=train_ratio,
        val_ratio=val_ratio,
    )

    all_rows = sorted(
        [*eligible_records, *unverified_records],
        key=lambda r: r["experiment_key"],
    )

    out_dir = dataset_dir(dataset_id)
    splits_ref = write_parquet_atomic(
        store,
        f"{out_dir}/splits.parquet",
        pa.Table.from_pylist(all_rows, schema=_SPLITS_SCHEMA),
    )

    split_counts: dict[str, int] = {}
    for r in all_rows:
        split_counts[r["split"]] = split_counts.get(r["split"], 0) + 1

    manifest_core: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "dataset_id": dataset_id,
        "run_ids": sorted(set(run_ids)),
        "step": step,
        "feature_set_id": feature_set_id,
        "feature_set_hash": bundle.hashes[fs_key],
        "label_set_id": label_set_id,
        "label_set_hash": bundle.hashes[ls_key],
        "split_strategy": split_strategy,
        "seed": seed,
        "code_version": code_version,
        "excluded_experiments": excluded_count,
        "split_counts": split_counts,
        "splits_ref": splits_ref.to_dict(),
    }
    content_hash, _ = hash_canonical(manifest_core)
    manifest = {
        **manifest_core,
        "content_hash": content_hash,
        "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    store.write_atomic(f"{out_dir}/manifest.json", (json.dumps(manifest, indent=2) + "\n").encode("utf-8"))
    return manifest


def _assign_grouped_splits(
    records: list[dict[str, Any]],
    split_strategy: str,
    seed: int,
    train_ratio: float,
    val_ratio: float,
) -> None:
    """Assign train/val/test strictly grouped by experiment_key (or scenario_id), never splitting an experiment."""
    rng = random.Random(seed)
    healthy = [r for r in records if r["fault_type"] == "none"]
    faulty = [r for r in records if r["fault_type"] != "none"]

    # Always keep at least one healthy baseline experiment in train for semi-supervised fitting.
    if healthy:
        healthy_sorted = sorted(healthy, key=lambda r: r["experiment_key"])
        healthy_sorted[0]["split"] = "train"
        for r in healthy_sorted[1:]:
            r["split"] = "test" if len(faulty) == 0 else "train"

    if not faulty:
        return

    group_key_fn = (
        (lambda r: r["scenario_id"])
        if split_strategy == "holdout_scenario"
        else (lambda r: r["experiment_key"])
    )
    groups: dict[str, list[dict[str, Any]]] = {}
    for r in faulty:
        groups.setdefault(group_key_fn(r), []).append(r)

    group_names = sorted(groups.keys())
    rng.shuffle(group_names)

    n = len(group_names)
    if n == 1:
        # Single faulty group: assign to test if healthy already covers train, else train.
        target_split = "test" if healthy else "train"
        for r in groups[group_names[0]]:
            r["split"] = target_split
        return

    n_train = max(1 if not healthy else 0, int(round(n * train_ratio)))
    n_train = min(n_train, n - 1)  # leave at least 1 faulty group for val/test
    n_val = int(round(n * val_ratio)) if val_ratio > 0 else 0
    if n_train + n_val >= n:
        n_val = max(0, n - 1 - n_train)

    for idx, gname in enumerate(group_names):
        if idx < n_train:
            sp = "train"
        elif idx < n_train + n_val:
            sp = "val"
        else:
            sp = "test"
        for r in groups[gname]:
            r["split"] = sp
