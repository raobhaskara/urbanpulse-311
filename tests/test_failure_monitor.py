"""Offline local monitoring, without running a daemon or submitting retries."""

import json
from types import SimpleNamespace
from unittest.mock import Mock

import dagster as dg
import pytest

from urbanpulse_311.definitions import defs
from urbanpulse_311.failure_monitor import failure_report


def synthetic(job, selected=(), steps=()):
    context = Mock(spec=dg.RunFailureSensorContext)
    context.dagster_run = SimpleNamespace(
        job_name=job, run_id="run-123", tags={}, asset_selection={dg.AssetKey(k) for k in selected},
    )
    context.partition_key = None
    context.failure_event = SimpleNamespace(job_failure_data=None, message="secret-token")
    context.instance.get_run_record_by_id.return_value = None
    context.get_step_failure_events.return_value = [
        SimpleNamespace(step_key=step, message="private-value", step_failure_data=None)
        for step in steps
    ]
    return context


def test_registered_sensor_on_real_failed_run(tmp_path, monkeypatch, api):
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path / "empty"))
    project = defs()
    job = project.resolve_job_def("nyc311_silver_recovery_job")
    sensor = project.get_repository_def().get_sensor_def("nyc311_run_failure_sensor")
    with dg.DagsterInstance.local_temp(str(tmp_path)) as instance:
        result = job.execute_in_process(instance=instance, raise_on_error=False)
        assert not result.success
        with dg.build_run_status_sensor_context(
            sensor_name=sensor.name,
            dagster_event=result.get_run_failure_event(),
            dagster_instance=instance,
            dagster_run=instance.get_run_by_id(result.run_id),
        ) as context:
            logger = Mock()
            monkeypatch.setattr(context.log, "error", logger)
            assert sensor(context) is None
            logger.assert_called_once()
            report = json.loads(logger.call_args.args[0])
        assert report["run_id"] == result.run_id
        assert report["job"] == job.name
        assert report["failed_steps"] == ["nyc311_silver_requests_current"]
        assert report["failed_at_utc"].endswith("+00:00")
        assert report["reason"] == "STEP_FAILURE"
        assert "receipts" in report["recovery"][0]
        assert len(instance.get_runs()) == 1
    api.assert_not_called()


@pytest.mark.parametrize("job", ["unrelated", "__ASSET_JOB"])
def test_ignore_foreign_work(job):
    context = synthetic(job, ["other_asset"], ["other_asset"])
    assert failure_report(context) is None


def test_partition_backfill_redaction():
    daily = "nyc311_bronze_requests"
    context = synthetic("__ASSET_JOB", [daily, "private-value"], [daily, "private-value"])
    context.dagster_run.tags.update({
        "dagster/partition": "2024-07-01", "dagster/backfill": "abc12345",
        "token": "secret-token",
    })
    report = failure_report(context)
    assert report["partition"] == "2024-07-01"
    assert report["backfill_id"] == "abc12345"
    assert report["failed_steps"] == report["selected_assets"] == [daily]
    assert "seal" in report["recovery"][0]
    assert all(value not in json.dumps(report) for value in ("secret-token", "private-value"))


@pytest.mark.parametrize("job", ["nyc311_source_health_job", "nyc311_historical_job",
                                 "nyc311_incremental_job", "nyc311_silver_recovery_job"])
def test_failure_before_first_step(job):
    context = synthetic(job)
    context.partition_key = "invalid raw data"
    report = failure_report(context)
    assert report["reason"] == "UNKNOWN"
    assert report["failed_steps"] == []
    assert report["failed_at_utc"] is report["partition"] is report["backfill_id"] is None
    assert "invalid raw data" not in json.dumps(report)


def test_conflict_category():
    context = synthetic("nyc311_incremental_job", steps=["nyc311_silver_requests_current"])
    context.get_step_failure_events.return_value[0].step_failure_data = SimpleNamespace(
        user_failure_data=SimpleNamespace(metadata={"conflict_count": 1, "status": "private-value"})
    )
    report = failure_report(context)
    assert report["reason"] == "SILVER_CONFLICT"
    assert "private-value" not in json.dumps(report)
