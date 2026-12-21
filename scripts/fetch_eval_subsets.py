"""Fetch compact, bounded real public dataset subsets for offline AR-IMMS evaluation.

Downloads strictly lightweight slices into ``.local-data/raw_datasets/`` (gitignored):
- SMD (Server Machine Dataset): machine-1-1 & machine-1-2 (capped to 7 days = 10,080 rows)
- LogHub: HDFS_2k.log & BGL_2k.log samples
- RCAEval: downloads diverse Online Boutique Parquet cases from Hugging Face (bounded by max_cases)
- Live Prometheus: optional snapshot of active metrics from local stack into telemetry/v1 Parquet
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from io import BytesIO
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import pyarrow as pa
import pyarrow.parquet as pq

SMD_BASE = "https://raw.githubusercontent.com/NetManAIOps/OmniAnomaly/master/ServerMachineDataset"
LOGHUB_BASE = "https://raw.githubusercontent.com/logpai/loghub/master"
RCAEVAL_HF_TREE_URL = "https://huggingface.co/api/datasets/phamquiluan/RCAEval/tree/main"
RCAEVAL_HF_FILE_BASE = "https://huggingface.co/datasets/phamquiluan/RCAEval/resolve/main"
MAX_SMD_ROWS = 7 * 1440  # 7 days @ 1m resolution


def _download_bytes(url: str, *, timeout: float = 30.0) -> bytes:
    req = Request(url, headers={"User-Agent": "ar-imms-eval-fetcher/1.0"})
    with urlopen(req, timeout=timeout) as resp:  # noqa: S310
        return resp.read()


def fetch_smd_subset(out_dir: Path, machines: tuple[str, ...] = ("machine-1-1", "machine-1-2")) -> dict[str, int]:
    results: dict[str, int] = {}
    for split in ("train", "test", "test_label"):
        (out_dir / split).mkdir(parents=True, exist_ok=True)
    for machine in machines:
        for split in ("train", "test", "test_label"):
            url = f"{SMD_BASE}/{split}/{machine}.txt"
            raw = _download_bytes(url)
            lines = raw.decode("utf-8", errors="ignore").splitlines()[:MAX_SMD_ROWS]
            target = out_dir / split / f"{machine}.txt"
            target.write_text("\n".join(lines) + "\n", encoding="utf-8")
            results[f"{split}/{machine}"] = len(lines)
    return results


def fetch_loghub_subset(out_dir: Path) -> dict[str, int]:
    out_dir.mkdir(parents=True, exist_ok=True)
    results: dict[str, int] = {}
    for name, url in (
        ("HDFS_2k.log", f"{LOGHUB_BASE}/HDFS/HDFS_2k.log"),
        ("BGL_2k.log", f"{LOGHUB_BASE}/BGL/BGL_2k.log"),
    ):
        raw = _download_bytes(url)
        target = out_dir / name
        target.write_bytes(raw)
        results[name] = len(raw.decode("utf-8", errors="ignore").splitlines())
    return results


RCAEVAL_SUITES = ("re1ob_", "re2ob_", "re3ob_", "re1ss_", "re2ss_", "re3ss_")


def _select_rcaeval_cases(dirs: list[str], max_cases: int) -> list[str]:
    """Select diverse OB + Sock Shop cases round-robin across (suite, service, fault)."""
    groups: dict[tuple[str, str, str], list[tuple[int, str]]] = {}
    for name in sorted(dirs):
        if not name.startswith(RCAEVAL_SUITES):
            continue
        parts = name.split("_")
        if len(parts) < 4:
            continue
        suite, service, fault = parts[0], parts[1], parts[2]
        try:
            run_num = int(parts[3])
        except ValueError:
            run_num = 99
        groups.setdefault((suite, service, fault), []).append((run_num, name))
    for key in groups:
        groups[key].sort(key=lambda item: (item[0], item[1]))

    selected: list[str] = []
    ordered_keys = sorted(groups.keys(), key=lambda k: (k[2], k[0], k[1]))
    round_idx = 0
    while len(selected) < max_cases:
        added = False
        for key in ordered_keys:
            items = groups[key]
            if round_idx < len(items):
                selected.append(items[round_idx][1])
                added = True
                if len(selected) >= max_cases:
                    break
        if not added:
            break
        round_idx += 1
    return selected


def _download_rcaeval_case(out_dir: Path, case_name: str) -> tuple[str, int, bool]:
    """Download one case's metrics.parquet, inject_time.txt, and optional logs.parquet."""
    case_dir = out_dir / case_name
    case_dir.mkdir(parents=True, exist_ok=True)
    pq_path = case_dir / "metrics.parquet"
    inj_path = case_dir / "inject_time.txt"
    log_path = case_dir / "logs.parquet"
    wants_logs = case_name.startswith(("re2", "re3"))

    if pq_path.exists() and pq_path.stat().st_size > 0 and inj_path.exists() and inj_path.stat().st_size > 0:
        existing_bytes = pq_path.stat().st_size + inj_path.stat().st_size
        if log_path.exists():
            existing_bytes += log_path.stat().st_size
        elif wants_logs:
            try:
                raw_log = _download_bytes(f"{RCAEVAL_HF_FILE_BASE}/{case_name}/logs.parquet", timeout=45.0)
                log_path.write_bytes(raw_log)
                existing_bytes += len(raw_log)
            except (HTTPError, URLError, TimeoutError, OSError):
                pass
        return case_name, existing_bytes, True

    case_bytes = 0
    for filename, target in (("metrics.parquet", pq_path), ("inject_time.txt", inj_path)):
        url = f"{RCAEVAL_HF_FILE_BASE}/{case_name}/{filename}"
        raw = _download_bytes(url, timeout=45.0)
        target.write_bytes(raw)
        case_bytes += len(raw)

    if wants_logs:
        try:
            raw_log = _download_bytes(f"{RCAEVAL_HF_FILE_BASE}/{case_name}/logs.parquet", timeout=45.0)
            log_path.write_bytes(raw_log)
            case_bytes += len(raw_log)
        except (HTTPError, URLError, TimeoutError, OSError):
            pass

    return case_name, case_bytes, False


def fetch_rcaeval_subset(
    out_dir: Path,
    max_cases: int = 500,
    *,
    max_bytes: int = 250 * 1024 * 1024,
    max_workers: int = 8,
) -> dict[str, object]:
    """Fetch a diverse Online Boutique + Sock Shop RCAEval slice bounded by ``max_bytes``."""
    out_dir.mkdir(parents=True, exist_ok=True)
    try:
        listing = json.loads(_download_bytes(RCAEVAL_HF_TREE_URL, timeout=20.0).decode("utf-8"))
        dirs = [e["path"] for e in listing if isinstance(e, dict) and e.get("type") == "directory"]
        cases = _select_rcaeval_cases(dirs, max_cases=max(1, max_cases))
        if not cases:
            return {"status": "unavailable", "reason": "No re1/re2/re3 OB/SS directories found on Hugging Face"}

        downloaded = 0
        skipped_existing = 0
        failed = 0
        total_bytes = 0
        suite_counts: Counter[str] = Counter()
        fetched_cases: list[str] = []

        # Process in bounded waves so total downloaded bytes stay within max_bytes.
        idx = 0
        wave_size = max(1, max_workers * 2)
        while idx < len(cases) and total_bytes < max_bytes:
            wave = cases[idx : idx + wave_size]
            idx += wave_size
            with ThreadPoolExecutor(max_workers=max(1, max_workers)) as pool:
                futs = [pool.submit(_download_rcaeval_case, out_dir, c) for c in wave]
                for fut in as_completed(futs):
                    try:
                        cname, cbytes, existed = fut.result()
                    except Exception:
                        failed += 1
                        continue
                    total_bytes += cbytes
                    fetched_cases.append(cname)
                    suite_counts[cname.split("_", 1)[0]] += 1
                    if existed:
                        skipped_existing += 1
                    else:
                        downloaded += 1

        return {
            "status": "ok",
            "source": "huggingface:phamquiluan/RCAEval",
            "downloaded": downloaded,
            "skipped_existing": skipped_existing,
            "failed": failed,
            "cases_count": len(fetched_cases),
            "total_bytes": total_bytes,
            "total_mb": round(total_bytes / (1024 * 1024), 2),
            "by_suite": dict(sorted(suite_counts.items())),
        }
    except (HTTPError, URLError, ValueError, TimeoutError, OSError) as exc:
        return {"status": "unavailable", "reason": str(exc)}


def snapshot_local_prometheus(out_parquet: Path, container: str = "ar-imms-prometheus-1") -> int:
    """Capture real metric samples from running Prometheus container into telemetry/v1 Parquet."""
    end_s = int(time.time())
    start_s = end_s - 3600
    query = "up"
    url = f"http://127.0.0.1:9090/api/v1/query_range?query={query}&start={start_s}&end={end_s}&step=60"
    try:
        raw = subprocess.check_output(
            ["docker", "exec", container, "wget", "-qO-", url],
            timeout=15,
            stderr=subprocess.DEVNULL,
        )
        data = json.loads(raw.decode("utf-8"))
    except Exception:
        return 0
    rows = []
    for series in data.get("data", {}).get("result", []):
        metric = series.get("metric", {})
        node_id = str(metric.get("node_id") or metric.get("instance") or metric.get("job") or "prom-target")
        metric_name = str(metric.get("__name__") or "up")
        for ts_s, val_str in series.get("values", []):
            try:
                rows.append({
                    "ts_ms": int(float(ts_s) * 1000),
                    "node_id": node_id,
                    "metric_name": metric_name,
                    "value": float(val_str),
                })
            except (TypeError, ValueError):
                continue
    if not rows:
        return 0
    out_parquet.parent.mkdir(parents=True, exist_ok=True)
    buf = BytesIO()
    pq.write_table(pa.Table.from_pylist(rows), buf, compression="zstd")
    out_parquet.write_bytes(buf.getvalue())
    return len(rows)


def _select_trace_candidates(out_dir: Path, max_cases: int) -> list[str]:
    """Select already-fetched re2ob_/re3ob_ cases prioritizing delay/loss faults."""
    if not out_dir.exists():
        return []
    priority_re2: list[str] = []
    other_re3: list[str] = []
    for p in sorted(out_dir.iterdir()):
        if not p.is_dir():
            continue
        name = p.name
        if name.startswith("re2ob_"):
            parts = name.split("_")
            if len(parts) >= 4 and parts[2] in {"delay", "loss"}:
                priority_re2.append(name)
        elif name.startswith("re3ob_"):
            other_re3.append(name)

    # Sort round-robin by run number then fault/service for even coverage.
    def _rr_key(name: str) -> tuple[int, str, str]:
        parts = name.split("_")
        try:
            run_n = int(parts[3]) if len(parts) >= 4 else 99
        except ValueError:
            run_n = 99
        return (run_n, parts[2] if len(parts) > 2 else "", parts[1] if len(parts) > 1 else "")

    priority_re2.sort(key=_rr_key)
    other_re3.sort(key=_rr_key)
    combined = priority_re2 + other_re3
    return combined[: max(0, max_cases)]


def fetch_rcaeval_traces_subset(
    out_dir: Path,
    *,
    max_trace_bytes: int = 85 * 1024 * 1024,
    max_cases: int = 15,
) -> dict[str, object]:
    """Download ``traces.parquet`` for a compact subset of re2ob/re3ob cases within budget."""
    if max_trace_bytes <= 0 or max_cases <= 0:
        return {"status": "skipped", "downloaded": 0, "total_bytes": 0, "total_mb": 0.0}

    candidates = _select_trace_candidates(out_dir, max_cases=max_cases)
    downloaded = 0
    skipped_existing = 0
    unavailable = 0
    total_bytes = 0
    included: list[str] = []

    for case_name in candidates:
        target = out_dir / case_name / "traces.parquet"
        if target.exists() and target.stat().st_size > 0:
            sz = target.stat().st_size
            if total_bytes + sz > max_trace_bytes:
                break
            total_bytes += sz
            skipped_existing += 1
            included.append(case_name)
            continue
        if total_bytes >= max_trace_bytes:
            break
        url = f"{RCAEVAL_HF_FILE_BASE}/{case_name}/traces.parquet"
        try:
            raw = _download_bytes(url, timeout=90.0)
        except (HTTPError, URLError, TimeoutError, OSError):
            unavailable += 1
            continue
        if total_bytes + len(raw) > max_trace_bytes:
            # Respect strict byte cap before persisting an oversized file.
            continue
        target.write_bytes(raw)
        total_bytes += len(raw)
        downloaded += 1
        included.append(case_name)

    return {
        "status": "ok" if (downloaded + skipped_existing) > 0 else "unavailable",
        "source": "huggingface:phamquiluan/RCAEval",
        "downloaded": downloaded,
        "skipped_existing": skipped_existing,
        "unavailable": unavailable,
        "cases_count": len(included),
        "total_bytes": total_bytes,
        "total_mb": round(total_bytes / (1024 * 1024), 2),
        "cases": included,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Fetch lightweight real evaluation dataset subsets")
    parser.add_argument("--data-root", default=".local-data")
    parser.add_argument("--max-rcaeval-cases", type=int, default=500)
    parser.add_argument("--max-rcaeval-mb", type=int, default=250)
    parser.add_argument("--max-trace-mb", type=int, default=85)
    parser.add_argument("--max-trace-cases", type=int, default=15)
    args = parser.parse_args()

    root = Path(args.data_root)
    raw_root = root / "raw_datasets"
    summary: dict[str, object] = {}

    try:
        summary["smd"] = fetch_smd_subset(raw_root / "smd")
    except Exception as exc:
        summary["smd"] = {"error": str(exc)}
        print(f"WARN: SMD fetch failed: {exc}", file=sys.stderr)

    try:
        summary["loghub"] = fetch_loghub_subset(raw_root / "loghub")
    except Exception as exc:
        summary["loghub"] = {"error": str(exc)}
        print(f"WARN: LogHub fetch failed: {exc}", file=sys.stderr)

    summary["rcaeval"] = fetch_rcaeval_subset(
        raw_root / "rcaeval",
        max_cases=args.max_rcaeval_cases,
        max_bytes=max(1, args.max_rcaeval_mb) * 1024 * 1024,
    )
    summary["rcaeval_traces"] = fetch_rcaeval_traces_subset(
        raw_root / "rcaeval",
        max_trace_bytes=max(0, args.max_trace_mb) * 1024 * 1024,
        max_cases=max(0, args.max_trace_cases),
    )
    summary["live_prometheus_rows"] = snapshot_local_prometheus(
        root / "telemetry" / "v1" / "live-prom" / "part-000.parquet"
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
