"""Fetch compact, bounded real public dataset subsets for offline AR-IMMS evaluation.

Downloads strictly lightweight slices into ``.local-data/raw_datasets/`` (gitignored):
- SMD (Server Machine Dataset): machine-1-1 & machine-1-2 (capped to 7 days = 10,080 rows)
- LogHub: HDFS_2k.log & BGL_2k.log samples
- RCAEval: attempts lightweight GitHub raw CSV listing (bounded to max_cases)
- Live Prometheus: optional snapshot of active metrics from local stack into telemetry/v1 Parquet
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from io import BytesIO
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import pyarrow as pa
import pyarrow.parquet as pq

SMD_BASE = "https://raw.githubusercontent.com/NetManAIOps/OmniAnomaly/master/ServerMachineDataset"
LOGHUB_BASE = "https://raw.githubusercontent.com/logpai/loghub/master"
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


def fetch_rcaeval_subset(out_dir: Path, max_cases: int = 12) -> dict[str, object]:
    """Attempt fetching a small slice of real CSV cases from public RCAEval GitHub/Zenodo metadata."""
    out_dir.mkdir(parents=True, exist_ok=True)
    api_url = "https://api.github.com/repos/phamquiluan/RCAEval/contents/data"
    try:
        listing = json.loads(_download_bytes(api_url, timeout=15.0).decode("utf-8"))
        return {"status": "listed", "entries": [e.get("name") for e in listing if isinstance(e, dict)][:max_cases]}
    except (HTTPError, URLError, ValueError, TimeoutError) as exc:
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


def main() -> int:
    parser = argparse.ArgumentParser(description="Fetch lightweight real evaluation dataset subsets")
    parser.add_argument("--data-root", default=".local-data")
    parser.add_argument("--max-rcaeval-cases", type=int, default=12)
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

    summary["rcaeval"] = fetch_rcaeval_subset(raw_root / "rcaeval", max_cases=args.max_rcaeval_cases)
    summary["live_prometheus_rows"] = snapshot_local_prometheus(
        root / "telemetry" / "v1" / "live-prom" / "part-000.parquet"
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
