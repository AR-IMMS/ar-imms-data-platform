from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from arimms_dp.metrics.aligner import align_experiment
from storage.config_loader import load_bundle
from eval.datasets.builder import build_dataset
from arimms_dp.logs.runner import enrich_experiment
from eval.harness.runner import run_evaluation
from arimms_dp.metrics.features.engine import build_features
from storage.aligned_reader import AlignedReader
from storage.gt_reader import GroundTruthReader
from storage.layout import dataset_dir, parse_experiment_id, quality_report_path
from storage.store import LocalFSStore
from eval.golden.labels import build_labels
from eval.golden.quality import discover_run_experiments, run_quality_gates
from eval.golden.synth import generate_synthetic_run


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

    p_es = sub.add_parser("eval-snapshots", help="Run unified snapshot eval suite across RCAEval/SMD/LogHub/live Parquet")
    _add_common_flags(p_es)
    p_es.add_argument("--report-out", default="eval-snapshots-report.json")
    p_es.add_argument("--release-id", default="rel-local-eval")
    p_es.add_argument("--mlflow-uri", default="")
    p_es.add_argument("--rcaeval-dir", default="")
    p_es.add_argument("--max-rcaeval-cases", type=int, default=500)
    p_es.add_argument("--smd-dir", default="")
    p_es.add_argument("--loghub-file", default="")
    p_es.add_argument("--parquet-prefix", default="telemetry/v1")

    p_pr = sub.add_parser("promote", help="Promote an immutable ReleaseManifestV1 to shadow/canary/production")
    _add_common_flags(p_pr)
    p_pr.add_argument("--release-id", required=True)
    p_pr.add_argument("--alias", default="production", choices=["shadow", "canary", "production"])
    p_pr.add_argument("--report-path", required=True)
    p_pr.add_argument("--qdrant-snapshot-id", default=None)

    p_rb = sub.add_parser("rollback", help="Atomically roll back an alias to a prior immutable release")
    _add_common_flags(p_rb)
    p_rb.add_argument("--alias", default="production", choices=["shadow", "canary", "production"])
    p_rb.add_argument("--target-release-id", required=True)

    p_rag = sub.add_parser("eval-rag-chat", help="Run smoke or hard RAG & live chat benchmark")
    p_rag.add_argument("--suite", default="hard", choices=["smoke", "hard"])
    p_rag.add_argument("--mode", default="offline", choices=["offline", "live"])
    p_rag.add_argument("--runbooks-dir", default="definitions/runbooks")
    p_rag.add_argument("--synthetic-cases", default="definitions/eval/synthetic_incident_cases_v1.json")
    p_rag.add_argument("--distractors", default="definitions/eval/distractor_cases_v1.json")
    p_rag.add_argument("--embedder", default="local_hash")
    p_rag.add_argument("--sre-url", default="http://127.0.0.1:18090")
    p_rag.add_argument("--dispatch-token", default="")
    p_rag.add_argument("--delay-s", type=float, default=0.5)
    p_rag.add_argument("--timeout-s", type=float, default=60.0)
    p_rag.add_argument("--limit", type=int, default=0)
    p_rag.add_argument("--report-out", default="")
    p_rag.add_argument("--json-out", default="")

    p_exp = sub.add_parser("export-flywheel-golden", help="Export verified incident_cases from Qdrant")
    p_exp.add_argument("--qdrant-url", default=os.environ.get("QDRANT_URL", "http://127.0.0.1:6333"))
    p_exp.add_argument("--collection", default="incident_cases")
    p_exp.add_argument("--out-dir", default=".local-data/flywheel-export")

    args = parser.parse_args(argv)
    if args.cmd == "export-flywheel-golden":
        from eval.golden.flywheel_export import export_verified_cases

        summary = export_verified_cases(
            qdrant_url=args.qdrant_url,
            collection=args.collection,
            out_dir=Path(args.out_dir),
        )
        print(json.dumps(summary, indent=2))
        return 0

    if args.cmd == "eval-rag-chat":
        from eval.golden.rag_chat_benchmark import (
            render_benchmark_markdown,
            run_live_chat_benchmark,
            run_offline_benchmark,
        )

        golden_file = (
            Path("definitions/eval/golden_rag_chat_v1.json")
            if args.suite == "smoke"
            else Path("definitions/eval/golden_rag_chat_hard_v1.json")
        )
        distractor_path = Path(args.distractors) if args.suite == "hard" else None
        lim = args.limit if args.limit > 0 else None
        if args.mode == "offline":
            report = run_offline_benchmark(
                suite=args.suite,
                runbooks_dir=Path(args.runbooks_dir),
                synthetic_cases_path=Path(args.synthetic_cases),
                golden_path=golden_file,
                distractor_cases_path=distractor_path,
                embedder_provider=args.embedder,
                limit=lim,
            )
        else:
            token = args.dispatch_token or os.environ.get("SRE_AGENT_DISPATCH_TOKEN", "")
            report = run_live_chat_benchmark(
                suite=args.suite,
                sre_url=args.sre_url,
                runbooks_dir=Path(args.runbooks_dir),
                synthetic_cases_path=Path(args.synthetic_cases),
                golden_path=golden_file,
                distractor_cases_path=distractor_path,
                dispatch_token=token,
                delay_s=args.delay_s,
                timeout_s=args.timeout_s,
                limit=lim,
            )
        md = render_benchmark_markdown(report)
        if args.report_out:
            out_md = Path(args.report_out)
            out_md.parent.mkdir(parents=True, exist_ok=True)
            out_md.write_text(md, encoding="utf-8")
        if args.json_out:
            out_json = Path(args.json_out)
            out_json.parent.mkdir(parents=True, exist_ok=True)
            out_json.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        print(md)
        return 0

    if args.cmd in {"eval-snapshots", "promote", "rollback"}:
        store = LocalFSStore(args.data_root)
        if args.cmd == "eval-snapshots":
            from eval.datasets.adapters import (
                load_live_r2_normal_snapshot,
                load_loghub_subset,
                load_rcaeval_subset,
                load_smd_subset,
            )
            from eval.harness.snapshot_eval import evaluate_golden_snapshots

            enrichment = Path("configs/topology_enrichment.yaml")
            rcaeval_dir = Path(args.rcaeval_dir) if args.rcaeval_dir else None
            smd_dir = Path(args.smd_dir) if args.smd_dir else None
            loghub_file = Path(args.loghub_file) if args.loghub_file else None
            cases = [
                *load_rcaeval_subset(store, root_dir=rcaeval_dir, max_cases=args.max_rcaeval_cases, enrichment_path=enrichment),
                *load_smd_subset(store, root_dir=smd_dir, enrichment_path=enrichment),
                *load_loghub_subset(store, log_file=loghub_file, enrichment_path=enrichment),
                *load_live_r2_normal_snapshot(store, parquet_prefix=args.parquet_prefix, enrichment_path=enrichment),
            ]
            report = evaluate_golden_snapshots(store, cases, release_id=args.release_id)
            out_path = Path(args.data_root) / args.report_out
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
            if args.mlflow_uri:
                from eval.mlflow_tracker import log_eval_run

                run_id = log_eval_run(
                    "arimms-snapshot-eval",
                    params={
                        "release_id": args.release_id,
                        "feature_set_hash": report["feature_set_hash"],
                        "cases_evaluated": report["cases_evaluated"],
                    },
                    metrics=report["metrics"],
                    tracking_uri=args.mlflow_uri,
                    artifact_path=out_path,
                    run_name=args.release_id,
                )
                print(f"mlflow logged: run_id={run_id}")
            print(f"eval-snapshots complete: report={out_path} gate_passed={report['gate_passed']} metrics={report['metrics']}")
            return 0 if report["gate_passed"] else 1

        from eval.promote import build_release_manifest, promote_release, rollback_release

        if args.cmd == "promote":
            rep = json.loads(Path(args.report_path).read_text(encoding="utf-8"))
            if not rep.get("gate_passed", False):
                print(f"error: refusing to promote failing eval report: {rep.get('gate_failures')}", file=sys.stderr)
                return 1
            manifest = build_release_manifest(
                release_id=args.release_id,
                feature_set_hash=str(rep["feature_set_hash"]),
                eval_metrics={k: float(v) for k, v in dict(rep["metrics"]).items() if v is not None},
                alias=args.alias,
                qdrant_snapshot_id=args.qdrant_snapshot_id,
            )
            ptr = promote_release(store, manifest, target_alias=args.alias)
            print(f"promoted: alias={ptr['alias']} release_id={ptr['release_id']}")
            return 0

        ptr = rollback_release(store, args.alias, args.target_release_id)
        print(f"rolled back: alias={ptr['alias']} release_id={ptr['release_id']}")
        return 0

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

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
