from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from arimms_dp.config import hash_canonical
from arimms_dp.io.layout import evaluation_dir
from arimms_dp.io.store import Store


def write_evaluation_reports(
    store: Store,
    eval_id: str,
    report_core: dict[str, Any],
) -> tuple[str, str, dict[str, Any]]:
    """Compute deterministic content_hash (excluding generated_at) and write report.json + report.md."""
    content_hash, _ = hash_canonical(report_core)
    full_report = {
        **report_core,
        "content_hash": content_hash,
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

    out_dir = evaluation_dir(eval_id)
    json_path = f"{out_dir}/report.json"
    md_path = f"{out_dir}/report.md"

    store.write_atomic(json_path, (json.dumps(full_report, indent=2) + "\n").encode("utf-8"))
    store.write_atomic(md_path, render_markdown_report(full_report).encode("utf-8"))
    return json_path, md_path, full_report


def render_markdown_report(rep: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append(f"# AR-IMMS Data Platform — Evaluation Report (`{rep['eval_id']}`)")
    lines.append("")
    prov = rep["provenance"]
    lines.append("## Provenance")
    lines.append("")
    lines.append(f"- **Dataset ID:** `{prov['dataset_id']}` (`{prov['dataset_content_hash'][:12]}`)")
    lines.append(f"- **FeatureSet Hash:** `{prov['feature_set_hash'][:12]}`")
    lines.append(f"- **LabelSet Hash:** `{prov['label_set_hash'][:12]}`")
    lines.append(f"- **EvalSuite Hash:** `{prov['eval_suite_hash'][:12]}`")
    lines.append(f"- **Seed:** `{prov['seed']}` · **Report Content Hash:** `{rep['content_hash'][:12]}`")
    lines.append("")

    for win_name in ("primary", "secondary"):
        win_data = rep.get("ad", {}).get(win_name)
        if not win_data:
            continue
        lines.append(f"## Anomaly Detection — `{win_name}` Label Window")
        lines.append("")
        lines.append("| Detector | Point P | Point R | Point F1 | Event F1 | PA-F1 (Optimistic) | Mean Delay (s) | FA/hr |")
        lines.append("|---|---|---|---|---|---|---|---|")
        for det_name, m in sorted(win_data.items()):
            pt = m["point"]
            ev = m["event"]
            pa_f1 = m["point_adjusted"]["point_adjusted_f1"]
            delay = f"{m['mean_detection_delay_s']:.1f}" if m["mean_detection_delay_s"] is not None else "N/A"
            lines.append(
                f"| `{det_name}` | {pt['precision']:.3f} | {pt['recall']:.3f} | {pt['f1']:.3f} | "
                f"{ev['event_f1']:.3f} | {pa_f1:.3f} | {delay} | {m['false_alarms_per_hour']:.2f} |"
            )
        lines.append("")

    # Slices section (specifically single_entity vs cascading + scenario/fault_type/host_scope/os)
    slices = rep.get("slices", {})
    if slices:
        lines.append("## Slice Breakdowns (`primary` window)")
        lines.append("")
        for slice_dim, buckets in sorted(slices.items()):
            lines.append(f"### Slice: `{slice_dim}`")
            lines.append("")
            lines.append("| Slice Value | Detector | Point F1 | Event F1 | Mean Delay (s) | Support Rows |")
            lines.append("|---|---|---|---|---|---|")
            for sval, det_map in sorted(buckets.items()):
                for det_name, sm in sorted(det_map.items()):
                    delay = f"{sm['mean_detection_delay_s']:.1f}" if sm["mean_detection_delay_s"] is not None else "N/A"
                    lines.append(
                        f"| `{sval}` | `{det_name}` | {sm['point_f1']:.3f} | {sm['event_f1']:.3f} | {delay} | {sm['support_rows']} |"
                    )
            lines.append("")

    # RCA section
    rca_data = rep.get("rca", {})
    if rca_data:
        lines.append("## Root Cause Analysis (RCA)")
        lines.append("")
        lines.append("| Detector Score Source | RCA Ranker | Cases | AC@1 | AC@3 | Precision@3 | MRR |")
        lines.append("|---|---|---|---|---|---|---|")
        for det_name, rankers in sorted(rca_data.items()):
            for r_name, rm in sorted(rankers.items()):
                ac1 = rm["ac_at_k"].get("1", 0.0)
                ac3 = rm["ac_at_k"].get("3", 0.0)
                p3 = rm["precision_at_k"].get("3", 0.0)
                lines.append(
                    f"| `{det_name}` | `{r_name}` | {rm['num_cases']} | {ac1:.3f} | {ac3:.3f} | {p3:.3f} | {rm['mrr']:.3f} |"
                )
        lines.append("")

    # Unverified (effect_not_verified) isolated evaluation slice
    unv = rep.get("unverified_experiments", {})
    lines.append("## Isolated Slice: `effect_not_verified` Experiments (Excluded from Training)")
    lines.append("")
    if unv.get("num_experiments", 0) == 0:
        lines.append("_No `effect_not_verified` experiments in this dataset._")
    else:
        lines.append(f"- **Experiments:** {unv['num_experiments']} (`{', '.join(unv.get('experiment_keys', []))}`)")
        lines.append("")
        lines.append("| Detector | Point F1 (primary window) | Event F1 | Alarm Rate |")
        lines.append("|---|---|---|---|")
        for det_name, um in sorted(unv.get("detectors", {}).items()):
            lines.append(
                f"| `{det_name}` | {um['point']['f1']:.3f} | {um['event']['event_f1']:.3f} | {um['alarm_rate']:.3f} |"
            )
    lines.append("")
    return "\n".join(lines)
