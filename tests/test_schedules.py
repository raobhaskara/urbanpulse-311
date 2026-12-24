"""Evaluate ticks locally without submitting runs or reading project data."""

from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace

import dagster as dg
import pytest

from urbanpulse_311.definitions import defs
from urbanpulse_311.schedules import build_schedules

TICK = datetime(2026, 12, 24, tzinfo=UTC)


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    for key in ("NYC311_INCREMENTAL_CRON", "NYC311_HEALTH_CRON", "NYC311_INCREMENTAL_MAINTENANCE"):
        monkeypatch.delenv(key, raising=False)


@pytest.fixture
def instance(tmp_path):
    with dg.DagsterInstance.local_temp(str(tmp_path)) as local:
        yield local


def evaluate(schedule, instance, tick=TICK):
    with dg.build_schedule_context(instance=instance, scheduled_execution_time=tick) as context:
        return schedule.evaluate_tick(context)


def test_registered_schedules(instance):
    schedules = {s.name: s for s in defs().schedules}
    health = schedules["nyc311_source_health_schedule"]
    incremental = schedules["nyc311_incremental_schedule"]
    assert (health.job_name, health.cron_schedule) == ("nyc311_source_health_job", "30 */6 * * *")
    assert (incremental.job_name, incremental.cron_schedule) == ("nyc311_incremental_job", "0 */2 * * *")
    for schedule in schedules.values():
        assert schedule.execution_timezone == "UTC"
        assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
    request, = evaluate(health, instance, TICK + timedelta(minutes=30)).run_requests
    assert not request.run_config
    assert not instance.get_runs()


def test_overrides(monkeypatch):
    monkeypatch.setenv("NYC311_INCREMENTAL_CRON", "15 */4 * * *")
    monkeypatch.setenv("NYC311_HEALTH_CRON", "45 6 * * *")
    health, incremental = build_schedules()
    assert (health.cron_schedule, incremental.cron_schedule) == ("45 6 * * *", "15 */4 * * *")
    assert health.default_status == incremental.default_status == dg.DefaultScheduleStatus.STOPPED


@pytest.mark.parametrize("key", ["NYC311_INCREMENTAL_CRON", "NYC311_HEALTH_CRON"])
def test_invalid_cron(monkeypatch, key):
    monkeypatch.setenv(key, "65 * * * *")
    with pytest.raises(dg.DagsterInvalidDefinitionError, match="cron"):
        build_schedules()


def test_tick_identity_and_no_ingestion_overrides(instance):
    _, schedule = build_schedules()
    request, = evaluate(schedule, instance).run_requests
    same, = evaluate(schedule, instance, TICK.astimezone(timezone(timedelta(hours=-8)))).run_requests
    later, = evaluate(schedule, instance, TICK + timedelta(hours=2)).run_requests
    assert request.run_key == same.run_key == "nyc311_incremental:2026-12-24T00:00:00+00:00"
    assert later.run_key != request.run_key
    assert request.tags["urbanpulse/workload"] == "incremental"
    assert request.tags["urbanpulse/scheduled_utc"] == TICK.isoformat()
    assert not request.run_config and not instance.get_runs()


def test_maintenance(monkeypatch, instance):
    monkeypatch.setenv("NYC311_INCREMENTAL_MAINTENANCE", "true")
    _, schedule = build_schedules()
    result = evaluate(schedule, instance)
    assert not result.run_requests and "maintenance" in result.skip_message
    monkeypatch.setenv("NYC311_INCREMENTAL_MAINTENANCE", "maybe")
    with pytest.raises(ValueError, match="MAINTENANCE"):
        build_schedules()


@pytest.mark.parametrize(("job", "asset", "status"), [
    ("nyc311_incremental_job", None, dg.DagsterRunStatus.QUEUED),
    ("nyc311_silver_recovery_job", None, dg.DagsterRunStatus.STARTED),
    ("nyc311_historical_job", None, dg.DagsterRunStatus.STARTING),
    ("__ASSET_JOB", "nyc311_bronze_requests", dg.DagsterRunStatus.CANCELING),
    ("__ASSET_JOB", "nyc311_bronze_incremental", dg.DagsterRunStatus.NOT_STARTED),
    ("__ASSET_JOB", "nyc311_silver_requests_current", dg.DagsterRunStatus.STARTED),
])
def test_busy_writer(monkeypatch, instance, job, asset, status):
    def active_runs(self, *, filters):
        assert status in filters.statuses
        assert dg.DagsterRunStatus.SUCCESS not in filters.statuses
        return [SimpleNamespace(job_name=job, run_id="busy", status=status,
                                asset_selection={dg.AssetKey(asset)} if asset else None)]

    monkeypatch.setattr(dg.DagsterInstance, "get_runs", active_runs)
    _, schedule = build_schedules()
    result = evaluate(schedule, instance)
    assert not result.run_requests and "busy" in result.skip_message


def test_profile_and_finished_writer_do_not_block(instance):
    project = defs()
    instance.create_run_for_job(project.resolve_job_def("nyc311_source_health_job"),
                                status=dg.DagsterRunStatus.STARTED)
    instance.create_run_for_job(project.resolve_job_def("nyc311_incremental_job"),
                                status=dg.DagsterRunStatus.SUCCESS)
    _, schedule = build_schedules()
    assert len(evaluate(schedule, instance).run_requests) == 1
