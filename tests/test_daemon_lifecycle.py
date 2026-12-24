"""Restart drills against temporary SQLite using the pinned Dagster scheduler.

No daemon, live workspace or submission endpoint is started. Synthetic state
exists only in the temporary home and all NYC transport is mocked.
"""

import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from shutil import copyfile
from types import SimpleNamespace
from uuid import uuid4

import dagster as dg
import pytest
from dagster._core.remote_representation.external import RemoteRepository
from dagster._core.remote_representation.handle import RepositoryHandle
from dagster._core.remote_representation.external_data import RepositorySnap
from dagster._core.scheduler.instigation import (
    InstigatorState, InstigatorStatus, InstigatorType, ScheduleInstigatorData,
    SensorInstigatorData, TickData, TickStatus,
)
from dagster._daemon.controller import get_daemon_statuses
from dagster._daemon.types import DaemonHeartbeat
from dagster._scheduler import scheduler

from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.definitions import defs
from urbanpulse_311.storage.checkpoints import Checkpoints, committed_updates
from urbanpulse_311.storage.incremental import publish_updates
from urbanpulse_311.storage.observations import ObservationStore
from tests.test_sensors import tick
from tests.test_silver import FLOOR, execute, publish_changes, row

START = datetime(2026, 12, 20, 0, 1, tzinfo=UTC)


@pytest.fixture
def home(tmp_path, monkeypatch):
    path = tmp_path / "home"
    path.mkdir()
    copyfile(Path(__file__).parents[1] / "config/dagster.yaml", path / "dagster.yaml")
    monkeypatch.setenv("DAGSTER_HOME", str(path))
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path / "data"))
    monkeypatch.delenv("NYC311_INCREMENTAL_MAINTENANCE", raising=False)
    monkeypatch.delenv("NYC311_INCREMENTAL_CRON", raising=False)
    return str(path)


def repository():
    repo = defs().get_repository_def()
    return RemoteRepository(
        RepositorySnap.from_def(repo),
        repository_handle=RepositoryHandle.for_test(location_name="test", repository_name=repo.name),
        auto_materialize_use_sensors=True,
    )


def test_heartbeat_gap_and_replacement(home):
    now = START.timestamp()

    def healthy(instance, at):
        status = get_daemon_statuses(instance, ["SCHEDULER"], curr_time_seconds=at)["SCHEDULER"]
        assert status.required
        return status.healthy

    with dg.DagsterInstance.local_temp(home) as instance:
        assert not healthy(instance, now)
        instance.add_daemon_heartbeat(DaemonHeartbeat(now, "SCHEDULER", "first", None))
        assert healthy(instance, now + 1)
    with dg.DagsterInstance.local_temp(home) as restarted:
        assert not healthy(restarted, now + 3600)
        restarted.add_daemon_heartbeat(DaemonHeartbeat(now + 3600, "SCHEDULER", "second", None))
        assert healthy(restarted, now + 3601)


def test_stored_toggle_and_failure_cursor_survive_restart(home):
    sensor = repository().get_sensor("nyc311_run_failure_sensor")
    project = defs()
    monitor = project.get_repository_def().get_sensor_def(sensor.name)
    assert not sensor.get_current_instigator_state(None).is_running
    with dg.DagsterInstance.local_temp(home) as instance:
        with dg.build_sensor_context(instance=instance) as context:
            initial = monitor.evaluate_tick(context)
        assert initial.cursor and not initial.run_requests
        instance.add_instigator_state(InstigatorState(
            sensor.get_remote_origin(), InstigatorType.SENSOR, InstigatorStatus.RUNNING,
            SensorInstigatorData(cursor=initial.cursor),
        ))
        run = instance.create_run_for_job(
            project.resolve_job_def("nyc311_incremental_job"), status=dg.DagsterRunStatus.STARTED,
        )
        instance.report_run_failed(run)
    sensor = repository().get_sensor(sensor.name)
    with dg.DagsterInstance.local_temp(home) as restarted:
        state = restarted.get_instigator_state(sensor.get_remote_origin_id(), sensor.selector_id)
        assert sensor.get_current_instigator_state(state).is_running
        assert state.instigator_data.cursor == initial.cursor
        with dg.build_sensor_context(instance=restarted, cursor=state.instigator_data.cursor) as context:
            observed = monitor.evaluate_tick(context)
        reaction, = observed.dagster_run_reactions
        assert reaction.dagster_run.run_id == run.run_id and reaction.error is None
        assert not observed.run_requests and observed.cursor != initial.cursor
        advanced = state.with_data(SensorInstigatorData(cursor=observed.cursor))
        restarted.update_instigator_state(advanced.with_status(InstigatorStatus.STOPPED))
    with dg.DagsterInstance.local_temp(home) as stopped:
        state = stopped.get_instigator_state(sensor.get_remote_origin_id(), sensor.selector_id)
        assert not sensor.get_current_instigator_state(state).is_running
        # Evaluate manually without toggling the sensor or starting the daemon.
        with dg.build_sensor_context(instance=stopped, cursor=state.instigator_data.cursor) as context:
            repeat = monitor.evaluate_tick(context)
        assert not repeat.dagster_run_reactions and not repeat.run_requests
        assert len(stopped.get_runs()) == 1


@pytest.mark.parametrize("interrupted", [False, True])
def test_scheduler_reopens_persistent_ticks(home, monkeypatch, interrupted):
    schedule = repository().get_schedule("nyc311_incremental_schedule")
    assert not schedule.get_current_instigator_state(None).is_running
    origin = schedule.get_remote_origin_id()
    selector = schedule.selector_id
    with dg.DagsterInstance.local_temp(home) as instance:
        instance.add_instigator_state(InstigatorState(
            schedule.get_remote_origin(), InstigatorType.SCHEDULE, InstigatorStatus.RUNNING,
            ScheduleInstigatorData(schedule.cron_schedule, start_timestamp=START.timestamp()),
        ))
        if interrupted:
            previous = instance.create_tick(TickData(
                instigator_origin_id=origin, selector_id=selector, instigator_name=schedule.name,
                instigator_type=InstigatorType.SCHEDULE, status=TickStatus.STARTED,
                timestamp=START.replace(hour=2, minute=0).timestamp(),
            ))

    due = []
    end = START + timedelta(hours=2 if interrupted else 8)

    def intercept(workspace, logger, remote, scheduled_time, zone, context, *args):
        due.append(scheduled_time)
        context.update_state(TickStatus.SKIPPED, skip_reason="Offline submission boundary")
        return iter(())

    monkeypatch.setattr(scheduler, "_schedule_runs_at_time", intercept)
    schedule = repository().get_schedule(schedule.name)
    with dg.DagsterInstance.local_temp(home) as restarted:
        for _ in range(2):
            state = restarted.get_instigator_state(origin, selector)
            assert schedule.get_current_instigator_state(state).is_running
            list(scheduler.launch_scheduled_runs_for_schedule_iterator(
                workspace_process_context=SimpleNamespace(instance=restarted),
                logger=logging.getLogger(__name__), remote_schedule=schedule, schedule_state=state,
                end_datetime_utc=end, max_catchup_runs=5, max_tick_retries=0,
                tick_retention_settings={}, schedule_debug_crash_flags=None,
                submit_threadpool_executor=None, in_memory_last_iteration_timestamp=None,
            ))
        assert due == [end.replace(minute=0)]
        saved, = restarted.get_ticks(origin, selector)
        assert saved.status == TickStatus.SKIPPED
        if interrupted:
            assert saved.tick_id == previous.tick_id
        assert not restarted.get_runs()


def test_pending_recovery_then_receipt_reconciliation(home, tmp_path, api, published, monkeypatch):
    root = tmp_path / "data"
    store = ObservationStore(root)
    with dg.DagsterInstance.local_temp(home) as instance:
        with monkeypatch.context() as patch:
            def interrupt(*args, **kwargs):
                raise RuntimeError("before SQLite commit")

            patch.setattr(Checkpoints, "commit_verified", interrupt)
            with pytest.raises(RuntimeError, match="before SQLite"):
                publish_changes(root, api, published, [row()])
        api.reset_mock()
        assert "pending incremental" in tick(instance).skip_message
        assert not committed_updates(store)

    with dg.DagsterInstance.local_temp(home) as restarted:
        assert "pending incremental" in tick(restarted).skip_message
        with defs().resources["socrata"].process_config_and_initialize_cm() as resource:
            result = publish_updates(store, resource, str(uuid4()), FLOOR)
        assert result["recovered"]
        commit, = committed_updates(store)
        assert commit.observation_id == result["observation_id"]
        request, = tick(restarted).run_requests
    with dg.DagsterInstance.local_temp(home) as reopened:
        repeat, = tick(reopened).run_requests
        assert repeat.run_key == request.run_key
        assert execute(root)["inserted"] == 1
        assert "No pending" in tick(reopened).skip_message
        assert committed_updates(store) == [commit]
    api.assert_not_called()


def test_missing_checkpoint_after_restart_blocks_catchup(home, tmp_path, api, published):
    root = tmp_path / "data"
    with dg.DagsterInstance.local_temp(home):
        publish_changes(root, api, published, [row()])
        assert execute(root)["inserted"] == 1
    # Simulate restoring a newer DuckDB than the checkpoint in this fixture only.
    ledger = Checkpoints(root, FLOOR).path
    ledger.rename(ledger.with_suffix(".backup"))
    with dg.DagsterInstance.local_temp(home) as restarted:
        with pytest.raises(ContractError, match="Check backups"):
            tick(restarted)
        assert not ledger.exists()
        assert not restarted.get_runs()
    api.assert_not_called()
