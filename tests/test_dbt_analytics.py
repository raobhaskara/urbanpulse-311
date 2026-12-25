"""Inspect the parsed dbt graph offline without launching dbt or opening DuckDB."""

import dagster as dg
from dagster_dbt import DbtCliResource

from urbanpulse_311.concurrency import SILVER_POOL, WRITER_TAGS
from urbanpulse_311.definitions import defs
from urbanpulse_311.jobs import nyc311_analytics_job, nyc311_quality_job
from urbanpulse_311.schedules import WRITER_ASSETS, WRITER_JOBS


def test_gold_lineage_and_writer_controls():
    project = defs()
    staging = dg.AssetKey("stg_311_requests")
    fact = dg.AssetKey("fct_311_requests")
    gold = project.resolve_assets_def(staging)
    assert gold.group_names_by_key == {key: "gold" for key in gold.keys}
    assert gold.asset_deps[staging] == {dg.AssetKey("nyc311_silver_requests_current")}
    assert gold.asset_deps[fact] == {staging}
    for mart in ("mart_daily_requests", "mart_borough_summary", "mart_agency_performance"):
        assert gold.asset_deps[dg.AssetKey(mart)] == {fact}

    job = project.resolve_job_def("nyc311_analytics_job")
    assert isinstance(project.resources["dbt"], DbtCliResource)
    assert set(job.graph.node_names()) == {gold.op.name}
    assert gold.op.pool == SILVER_POOL
    assert WRITER_TAGS.items() <= job.run_tags.items()
    assert job.name in WRITER_JOBS and gold.keys <= WRITER_ASSETS


def test_quality_and_analytics_are_independent():
    project = defs()
    graph = project.resolve_asset_graph()
    gold = project.resolve_assets_def(dg.AssetKey("fct_311_requests"))
    analytics = nyc311_analytics_job.selection
    quality = nyc311_quality_job.selection
    assert analytics.resolve(graph) == gold.keys
    assert len(gold.keys) == 5 and len(gold.check_keys) == 9
    assert analytics.resolve_checks(graph) == gold.check_keys
    assert not quality.resolve(graph)
    native_checks = quality.resolve_checks(graph)
    assert len(native_checks) == 5
    assert native_checks.isdisjoint(gold.check_keys)
    assert native_checks | gold.check_keys == graph.asset_check_keys
