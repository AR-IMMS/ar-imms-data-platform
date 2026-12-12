from __future__ import annotations

import pytest

from arimms_dp.agent.config import AgentSettings
from arimms_dp.agent.tools.runbooks import load_runbooks, rank_runbooks_bm25


@pytest.mark.parametrize(
    "query,symptoms,asset_type,expected_runbook",
    [
        (
            "downstream dependency outage 502 connection refused on edge-worker",
            ["error_rate spike", "502 bad gateway"],
            "WORKLOAD",
            "rb-dependency-outage",
        ),
        (
            "container exited with oomkill exit code 137",
            ["out of memory", "rss spike"],
            "WORKLOAD",
            "rb-oom-exit-137",
        ),
        (
            "high cpu stress causing p95 latency spike",
            ["latency_p95_ms high", "cpu utilization high"],
            "WORKLOAD",
            "rb-cpu-stress-latency",
        ),
        (
            "stale telemetry >90s missing_data scrape failure",
            ["staleness > 90s", "no recent samples"],
            "NODE",
            "rb-stale-missing-telemetry",
        ),
    ],
)
def test_bm25_matches_expected_demo_runbook_top1(query, symptoms, asset_type, expected_runbook):
    settings = AgentSettings.from_env()
    docs = load_runbooks(str(settings.definitions_dir.resolve()))
    assert len(docs) >= 6
    ranked = rank_runbooks_bm25(docs, query=query, asset_type=asset_type, symptoms=symptoms, k=3)
    assert ranked[0][0].runbook_id == expected_runbook
    assert ranked[0][0].steps
