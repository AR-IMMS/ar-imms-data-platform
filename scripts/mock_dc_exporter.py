"""Zero-dependency Prometheus mock exporter for local DC incident scenario testing.

Usage:
    python scripts/mock_dc_exporter.py --port 9199 --node-id node-sim-01

Toggle scenarios via HTTP:
    curl -X POST http://127.0.0.1:9199/scenarios/thermal_spike
    curl -X POST http://127.0.0.1:9199/scenarios/disk_inode_full
    curl -X POST http://127.0.0.1:9199/scenarios/network_packet_drop
    curl -X POST http://127.0.0.1:9199/scenarios/cpu_memory_oom
    curl -X POST http://127.0.0.1:9199/scenarios/reset
"""

from __future__ import annotations

import argparse
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

VALID_SCENARIOS = {
    "normal",
    "thermal_spike",
    "disk_inode_full",
    "network_packet_drop",
    "cpu_memory_oom",
}


class ExporterState:
    def __init__(self, node_id: str) -> None:
        self.node_id = node_id
        self.lock = threading.Lock()
        self.scenario = "normal"
        self.last_ts = time.monotonic()
        self.cpu_idle_s = 1000.0
        self.disk_bytes = 500_000.0
        self.net_dropped = 0.0
        self.net_errors = 0.0

    def set_scenario(self, name: str) -> None:
        normalized = "normal" if name == "reset" else name
        if normalized not in VALID_SCENARIOS:
            raise ValueError(f"Unknown scenario: {name}")
        with self.lock:
            self.scenario = normalized

    def render_metrics(self) -> str:
        with self.lock:
            now = time.monotonic()
            dt = max(0.0, now - self.last_ts)
            self.last_ts = now
            sc = self.scenario
            nid = self.node_id

            if sc == "cpu_memory_oom":
                self.cpu_idle_s += dt * 0.03
                mem_ratio = 0.97
                load_1m = 11.4
                fs_used, fs_total = 40.0, 100.0
                inodes_free, inodes_total = 500_000.0, 1_000_000.0
                temp_c, fan_rpm = 64.0, 4200.0
                self.disk_bytes += dt * 2_000_000.0
            elif sc == "thermal_spike":
                self.cpu_idle_s += dt * 0.65
                mem_ratio = 0.52
                load_1m = 2.8
                fs_used, fs_total = 42.0, 100.0
                inodes_free, inodes_total = 650_000.0, 1_000_000.0
                temp_c, fan_rpm = 89.5, 900.0
                self.disk_bytes += dt * 150_000.0
            elif sc == "disk_inode_full":
                self.cpu_idle_s += dt * 0.72
                mem_ratio = 0.58
                load_1m = 3.1
                fs_used, fs_total = 96.5, 100.0
                inodes_free, inodes_total = 120.0, 1_000_000.0
                temp_c, fan_rpm = 48.0, 3200.0
                self.disk_bytes += dt * 45_000_000.0
            elif sc == "network_packet_drop":
                self.cpu_idle_s += dt * 0.70
                mem_ratio = 0.50
                load_1m = 1.9
                fs_used, fs_total = 40.0, 100.0
                inodes_free, inodes_total = 700_000.0, 1_000_000.0
                temp_c, fan_rpm = 46.0, 3100.0
                self.disk_bytes += dt * 100_000.0
                self.net_dropped += dt * 125.0
                self.net_errors += dt * 18.0
            else:
                self.cpu_idle_s += dt * 0.80
                mem_ratio = 0.42
                load_1m = 0.7
                fs_used, fs_total = 35.0, 100.0
                inodes_free, inodes_total = 820_000.0, 1_000_000.0
                temp_c, fan_rpm = 44.0, 3000.0
                self.disk_bytes += dt * 50_000.0

            labels = f'node_id="{nid}",host_name="{nid}"'
            lines = [
                "# HELP system_cpu_time_seconds_total Mock CPU time counter",
                "# TYPE system_cpu_time_seconds_total counter",
                f'system_cpu_time_seconds_total{{{labels},state="idle"}} {self.cpu_idle_s:.3f}',
                f"system_cpu_load_average_1m{{{labels}}} {load_1m:.2f}",
                f"system_memory_utilization_ratio{{{labels}}} {mem_ratio:.4f}",
                f'system_filesystem_usage_bytes{{{labels},state="used"}} {fs_used:.1f}',
                f'system_filesystem_usage_bytes{{{labels},state="total"}} {fs_total:.1f}',
                f"node_filesystem_files_free{{{labels}}} {inodes_free:.1f}",
                f"node_filesystem_files{{{labels}}} {inodes_total:.1f}",
                f"system_disk_io_bytes_total{{{labels}}} {self.disk_bytes:.1f}",
                f"system_network_dropped_total{{{labels}}} {self.net_dropped:.1f}",
                f"system_network_errors_total{{{labels}}} {self.net_errors:.1f}",
                f"node_hwmon_temp_celsius{{{labels}}} {temp_c:.2f}",
                f"node_hwmon_fan_rpm{{{labels}}} {fan_rpm:.1f}",
                "",
            ]
            return "\n".join(lines)


def make_handler(state: ExporterState) -> type[BaseHTTPRequestHandler]:
    class _Handler(BaseHTTPRequestHandler):
        def _send_json(self, code: int, payload: dict[str, object]) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/metrics":
                body = state.render_metrics().encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            if self.path == "/scenarios":
                with state.lock:
                    cur = state.scenario
                self._send_json(200, {"current": cur, "available": sorted(VALID_SCENARIOS)})
                return
            self._send_json(404, {"error": "not_found"})

        def do_POST(self) -> None:  # noqa: N802
            if self.path.startswith("/scenarios/"):
                name = self.path.split("/scenarios/", 1)[1].strip()
                try:
                    state.set_scenario(name)
                except ValueError as exc:
                    self._send_json(400, {"error": str(exc)})
                    return
                with state.lock:
                    cur = state.scenario
                self._send_json(200, {"current": cur})
                return
            self._send_json(404, {"error": "not_found"})

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            _ = (format, args)

    return _Handler


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9199)
    parser.add_argument("--node-id", default="node-sim-01")
    args = parser.parse_args()
    state = ExporterState(args.node_id)
    server = ThreadingHTTPServer((args.host, args.port), make_handler(state))
    print(f"Mock DC exporter listening on http://{args.host}:{args.port}/metrics (node_id={args.node_id})")
    server.serve_forever()


if __name__ == "__main__":
    main()
