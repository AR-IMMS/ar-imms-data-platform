from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import sys
from pathlib import Path

from arimms_dp.align.runner import align_experiment
from arimms_dp.config import load_bundle
from arimms_dp.datasets.builder import build_dataset
from arimms_dp.enrich.runner import enrich_experiment
from arimms_dp.evaluation.runner import run_evaluation
from arimms_dp.features.engine import build_features
from arimms_dp.io.aligned_reader import AlignedReader
from arimms_dp.io.gt_reader import GroundTruthReader
from arimms_dp.io.layout import dataset_dir, parse_experiment_id, quality_report_path
from arimms_dp.io.store import LocalFSStore
from arimms_dp.labels.builder import build_labels
from arimms_dp.quality.gates import discover_run_experiments, run_quality_gates
from arimms_dp.runtime.envelope import Envelope
from arimms_dp.runtime.worker import JetStreamWorker, TaskOutcome, WorkerConfig
from arimms_dp.synth.generator import generate_synthetic_run


def _add_common_flags(p: argparse.ArgumentParser) -> None:
    p.add_argument("--data-root", default=os.environ.get("DP_DATA_ROOT", "./data"))
    p.add_argument("--definitions", default="definitions")
    p.add_argument("--schemas", default="schemas/definitions")
    p.add_argument("--step", default="15s")
    p.add_argument("--feature-set", default="base")
    p.add_argument("--label-set", default="fault-window")
    p.add_argument("--code-version", default=os.environ.get("DP_CODE_VERSION", "0.1.0-dev"))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="arimms-dp", description="AR-IMMS Data Platform Python CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_synth = sub.add_parser("synth", help="Generate deterministic synthetic L1 dataset")
    _add_common_flags(p_synth)
    p_synth.add_argument("--run-id", default="run-synth-01")
    p_synth.add_argument("--seed", type=int, default=42)

    for name in ("align", "enrich", "features", "labels"):
        sp = sub.add_parser(name, help=f"Run {name} for one experiment")
        _add_common_flags(sp)
        sp.add_argument("--experiment-id", required=True)

    p_q = sub.add_parser("quality", help="Run Phase 2 quality gates and write quality.json")
    _add_common_flags(p_q)
    p_q.add_argument("--run-id", required=True)

    p_rl = sub.add_parser("run-local", help="Run align -> enrich -> features -> labels -> quality on a run")
    _add_common_flags(p_rl)
    p_rl.add_argument("--run-id", required=True)

    p_ds = sub.add_parser("dataset", help="Build L4 immutable dataset with grouped splits")
    _add_common_flags(p_ds)
    p_ds.add_argument("--dataset-id", required=True)
    p_ds.add_argument("--run-ids", required=True, help="Comma-separated run IDs")
    p_ds.add_argument("--split-strategy", default="grouped_experiment", choices=["grouped_experiment", "holdout_scenario"])
    p_ds.add_argument("--seed", type=int, default=42)
    p_ds.add_argument("--train-ratio", type=float, default=0.5)

    p_ev = sub.add_parser("evaluate", help="Run AD + RCA benchmark suite and write report.json/report.md")
    _add_common_flags(p_ev)
    p_ev.add_argument("--dataset-id", required=True)
    p_ev.add_argument("--eval-id", required=True)
    p_ev.add_argument("--eval-suite", default="default")
    p_ev.add_argument("--seed", type=int, default=42)
    p_ev.add_argument("--git-sha", default="")

    p_w = sub.add_parser("worker", help="Run NATS JetStream pull worker")
    _add_common_flags(p_w)
    p_w.add_argument("--stage", required=True, choices=["align", "enrich", "features", "labels", "dataset", "evaluate"])
    p_w.add_argument("--nats-url", default=os.environ.get("NATS_URL", "nats://127.0.0.1:4222"))

    args = parser.parse_args(argv)
    bundle = load_bundle(Path(args.definitions), Path(args.schemas))
    store = LocalFSStore(args.data_root)

    if args.cmd == "synth":
        exps = generate_synthetic_run(store, bundle, run_id=args.run_id, seed=args.seed)
        print(f"synth generated: run_id={args.run_id} experiments={len(exps)} data_root={args.data_root}")
        return 0

    if args.cmd == "align":
        exp = parse_experiment_id(args.experiment_id)
        d = align_experiment(store, bundle, exp, step=args.step, code_version=args.code_version)
        print(f"align completed: {d}")
        return 0

    if args.cmd == "enrich":
        exp = parse_experiment_id(args.experiment_id)
        d = enrich_experiment(store, bundle, exp, step=args.step, code_version=args.code_version)
        print(f"enrich completed: {d}")
        return 0

    if args.cmd == "features":
        exp = parse_experiment_id(args.experiment_id)
        d = build_features(store, AlignedReader(store, step=args.step), bundle, exp, feature_set_id=args.feature_set, code_version=args.code_version)
        print(f"features completed: {d}")
        return 0

    if args.cmd == "labels":
        exp = parse_experiment_id(args.experiment_id)
        d = build_labels(store, GroundTruthReader(store), bundle, exp, label_set_id=args.label_set, step=args.step, code_version=args.code_version)
        print(f"labels completed: {d}")
        return 0

    if args.cmd == "quality":
        rep = run_quality_gates(store, bundle, args.run_id, step=args.step, feature_set_id=args.feature_set, label_set_id=args.label_set)
        print(f"quality report ({quality_report_path(args.run_id)}): passed={rep['passed']} experiments={rep['experiments_checked']}")
        if not rep["passed"]:
            print(json.dumps(rep, indent=2), file=sys.stderr)
            return 1
        return 0

    if args.cmd == "run-local":
        exps = discover_run_experiments(store, args.run_id)
        if not exps:
            print(f"error: no L1 experiments found for run_id={args.run_id}", file=sys.stderr)
            return 1
        ar = AlignedReader(store, step=args.step)
        gr = GroundTruthReader(store)
        for exp in exps:
            align_experiment(store, bundle, exp, step=args.step, code_version=args.code_version)
            enrich_experiment(store, bundle, exp, step=args.step, code_version=args.code_version)
            build_features(store, ar, bundle, exp, feature_set_id=args.feature_set, code_version=args.code_version)
            build_labels(store, gr, bundle, exp, label_set_id=args.label_set, step=args.step, code_version=args.code_version)
        rep = run_quality_gates(store, bundle, args.run_id, step=args.step, feature_set_id=args.feature_set, label_set_id=args.label_set)
        print(f"python run-local completed: run_id={args.run_id} experiments={len(exps)} quality_passed={rep['passed']}")
        return 0 if rep["passed"] else 1

    if args.cmd == "dataset":
        rids = [r.strip() for r in args.run_ids.split(",") if r.strip()]
        m = build_dataset(
            store,
            bundle,
            dataset_id=args.dataset_id,
            run_ids=rids,
            step=args.step,
            feature_set_id=args.feature_set,
            label_set_id=args.label_set,
            split_strategy=args.split_strategy,
            seed=args.seed,
            train_ratio=args.train_ratio,
            code_version=args.code_version,
        )
        print(f"dataset built: id={args.dataset_id} splits={m['split_counts']} content_hash={m['content_hash'][:12]}")
        return 0

    if args.cmd == "evaluate":
        jpath, mpath, rep = run_evaluation(
            store,
            bundle,
            dataset_id=args.dataset_id,
            eval_id=args.eval_id,
            eval_suite_id=args.eval_suite,
            seed=args.seed,
            git_sha=args.git_sha,
            code_version=args.code_version,
        )
        print(f"evaluation complete: json={jpath} md={mpath} content_hash={rep['content_hash'][:12]}")
        return 0

    if args.cmd == "worker":
        return asyncio.run(_run_worker(args, bundle, store))

    return 2


async def _run_worker(args: argparse.Namespace, bundle: object, store: LocalFSStore) -> int:
    import nats
    from arimms_dp.config import Bundle

    assert isinstance(bundle, Bundle)
    nc = await nats.connect(args.nats_url)
    js = nc.jetstream()
    ar = AlignedReader(store, step=args.step)
    gr = GroundTruthReader(store)

    def handle(env: Envelope) -> TaskOutcome:
        if args.stage == "dataset":
            ds_id = str(env.params.get("dataset_id") or f"ds-{env.run_id}")
            rids = list(env.params.get("run_ids") or [env.run_id])
            build_dataset(store, bundle, dataset_id=ds_id, run_ids=rids, step=args.step, feature_set_id=args.feature_set, label_set_id=args.label_set, code_version=args.code_version)
            return TaskOutcome(manifest_dir=dataset_dir(ds_id))
        if args.stage == "evaluate":
            ds_id = str(env.params.get("dataset_id") or f"ds-{env.run_id}")
            ev_id = str(env.params.get("eval_id") or f"eval-{env.run_id}")
            jpath, _, _ = run_evaluation(store, bundle, dataset_id=ds_id, eval_id=ev_id, code_version=args.code_version)
            return TaskOutcome(manifest_dir=str(Path(jpath).parent))

        exp = parse_experiment_id(env.experiment_key)
        if args.stage == "align":
            d = align_experiment(store, bundle, exp, step=args.step, code_version=args.code_version, task_id=env.task_id)
        elif args.stage == "enrich":
            d = enrich_experiment(store, bundle, exp, step=args.step, code_version=args.code_version, task_id=env.task_id)
        elif args.stage == "features":
            d = build_features(store, ar, bundle, exp, feature_set_id=args.feature_set, code_version=args.code_version, task_id=env.task_id)
        else:
            d = build_labels(store, gr, bundle, exp, label_set_id=args.label_set, step=args.step, code_version=args.code_version, task_id=env.task_id)
        return TaskOutcome(manifest_dir=d)

    stop_ev = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_ev.set)
        except NotImplementedError:
            pass

    worker = JetStreamWorker(js, WorkerConfig(consumer_name=args.stage), handle)
    print(f"arimms-dp worker listening on consumer={args.stage}...")
    try:
        await worker.run(stop_ev)
    finally:
        await nc.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
