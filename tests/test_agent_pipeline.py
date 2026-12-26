"""Call the decorated tool directly, with no inference or live service."""

import pytest

pytest.importorskip("strands")
from urbanpulse_311.agent.tools import pipeline


def test_recent_tool(monkeypatch):
    monkeypatch.setattr(pipeline, "read_recent_runs", lambda limit, job: {"args": [limit, job]})
    assert pipeline.get_recent_runs() == {"args": [10, None]}
    assert pipeline.get_recent_runs(2, "nyc311_quality_job") == {"args": [2, "nyc311_quality_job"]}


def test_failure_tools(monkeypatch):
    monkeypatch.setattr(pipeline, "read_failed_runs", lambda days, limit: {"args": [days, limit]})
    monkeypatch.setattr(pipeline, "read_failure_details", lambda run_id: {"id": run_id})
    assert pipeline.get_failed_runs() == {"args": [7, 10]}
    assert pipeline.get_run_failure_details("example") == {"id": "example"}


def test_freshness_tool(monkeypatch):
    monkeypatch.setattr(pipeline, "read_asset_freshness", lambda layer: {"layer": layer})
    assert pipeline.get_asset_freshness() == {"layer": "all"}
    assert pipeline.get_asset_freshness("silver") == {"layer": "silver"}
