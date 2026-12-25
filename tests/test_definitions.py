"""Exercise the same definitions entry point used by the Dagster code location."""

import socket
from typing import NoReturn

import dagster as dg
import pytest


def test_profile_loads_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbid_network(*args: object, **kwargs: object) -> NoReturn:
        pytest.fail("Definition loading attempted network access")

    monkeypatch.delenv("SOCRATA_APP_TOKEN", raising=False)
    monkeypatch.setattr(socket, "getaddrinfo", forbid_network)
    monkeypatch.setattr(socket.socket, "connect", forbid_network)

    from urbanpulse_311.definitions import defs
    from urbanpulse_311.partitions import nyc311_daily_partitions
    from urbanpulse_311.resources.socrata import SocrataResource

    project = defs()
    dg.Definitions.validate_loadable(project)
    assert {job.name for job in project.jobs} == {
        "nyc311_analytics_job", "nyc311_quality_job", "nyc311_source_health_job", "nyc311_incremental_job",
        "nyc311_historical_job", "nyc311_silver_recovery_job",
    }
    assert len(project.asset_checks) == 5
    assert {schedule.name for schedule in project.schedules} == {
        "nyc311_source_health_schedule", "nyc311_incremental_schedule",
    }
    assert all(s.default_status == dg.DefaultScheduleStatus.STOPPED for s in project.schedules)
    sensors = {item.name: item for item in project.sensors}
    assert set(sensors) == {"nyc311_silver_catchup_sensor", "nyc311_run_failure_sensor"}
    assert sensors["nyc311_run_failure_sensor"].default_status == dg.DefaultSensorStatus.STOPPED
    sensor = sensors["nyc311_silver_catchup_sensor"]
    assert sensor.name == "nyc311_silver_catchup_sensor"
    assert sensor.job_name == "nyc311_silver_recovery_job"
    assert sensor.default_status == dg.DefaultSensorStatus.STOPPED
    assert sensor.minimum_interval_seconds == 300

    key = dg.AssetKey("nyc311_source_profile")
    bronze_key = dg.AssetKey("nyc311_bronze_requests")
    silver_key = dg.AssetKey("nyc311_silver_requests_current")
    updates = dg.AssetKey("nyc311_bronze_incremental")
    assert {spec.key for spec in project.resolve_all_asset_specs()} == {
        key, bronze_key, silver_key, updates,
        dg.AssetKey("stg_311_requests"), dg.AssetKey("fct_311_requests"),
        dg.AssetKey("mart_daily_requests"), dg.AssetKey("mart_borough_summary"),
        dg.AssetKey("mart_agency_performance"),
    }
    incremental = project.resolve_assets_def(updates)
    assert incremental.partitions_def is None
    assert incremental.asset_deps[updates] == {key}
    assert incremental.op.pool == "nyc311_api"
    silver = project.resolve_assets_def(silver_key)
    assert silver.asset_deps[silver_key] == {bronze_key, updates}
    assert silver.op.pool == "nyc311_silver_writer"
    assert silver.partitions_def is None and silver.group_names_by_key[silver_key] == "silver"
    bronze = project.resolve_assets_def(bronze_key)
    assert bronze.is_executable and bronze.group_names_by_key[bronze_key] == "bronze"
    assert bronze.asset_deps[bronze_key] == {key}
    assert {"socrata", "bronze_parquet"} <= bronze.required_resource_keys
    profile = project.resolve_assets_def(key)
    assert bronze.partitions_def == nyc311_daily_partitions
    assert profile.partitions_def is None
    assert bronze.backfill_policy == dg.BackfillPolicy.multi_run(max_partitions_per_run=1)
    assert bronze.op.pool == profile.op.pool == "nyc311_api"
    assert profile.is_executable
    assert profile.group_names_by_key[key] == "source_monitoring"
    assert "socrata" in profile.required_resource_keys
    assert set(project.resources) == {"socrata", "bronze_parquet", "dbt"}
    assert isinstance(project.resources["socrata"], SocrataResource)
    assert project.resources["socrata"]._client is None
