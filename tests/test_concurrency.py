"""Exercise queue admission and operation slots in isolated persistent Dagster storage."""

import runpy
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from shutil import copyfile
from time import monotonic, sleep
from uuid import uuid4

import dagster as dg
import pytest
from dagster._core.remote_origin import RegisteredCodeLocationOrigin, RemoteRepositoryOrigin
from dagster._daemon.run_coordinator.queued_run_coordinator_daemon import QueuedRunCoordinatorDaemon

from urbanpulse_311.concurrency import SILVER_POOL, WRITER_TAGS
from urbanpulse_311.definitions import defs
from urbanpulse_311.resources.socrata import NYC_API_POOL
from tests.test_schedules import evaluate
from tests.test_sensors import tick
from tests.test_silver import DAY, publish

ROOT = Path(__file__).parents[1]
INIT = runpy.run_path(str(ROOT / "scripts/initialize_instance.py"))
SILVER = "nyc311_silver_requests_current"


@pytest.fixture
def local(tmp_path, monkeypatch):
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path / "data"))
    monkeypatch.delenv("NYC311_INCREMENTAL_MAINTENANCE", raising=False)
    home = tmp_path / "instance"
    home.mkdir()
    copyfile(ROOT / "config/dagster.yaml", home / "dagster.yaml")
    with dg.DagsterInstance.local_temp(str(home)) as instance:
        INIT["ensure_pools"](instance)
        assert INIT["writer_queue_configured"](instance)
        yield instance


def test_existing_instance_reports_missing_queue_rule(tmp_path):
    config = tmp_path / "dagster.yaml"
    config.write_text("{}", encoding="utf-8")
    with dg.DagsterInstance.local_temp(str(tmp_path)) as instance:
        INIT["ensure_pools"](instance)
        assert not INIT["writer_queue_configured"](instance)
        assert config.read_text(encoding="utf-8") == "{}"


def test_tag_only_writer_blocks_requests(local):
    # A writer can be identified even without asset selection or a known writer job name.
    local.create_run_for_job(defs().resolve_job_def("nyc311_source_health_job"),
                             tags=WRITER_TAGS, status=dg.DagsterRunStatus.STARTED)
    schedule = next(s for s in defs().schedules if s.name == "nyc311_incremental_schedule")
    assert "writer" in evaluate(schedule, local).skip_message
    assert "writer" in tick(local).skip_message


def test_explicit_silver_limit_is_preserved(local):
    storage = local.event_log_storage
    storage.set_concurrency_slots(SILVER_POOL, 2)
    with pytest.raises(RuntimeError, match=SILVER_POOL):
        INIT["ensure_pools"](local)
    assert storage.get_concurrency_info(SILVER_POOL).limit == 2
    assert storage.get_concurrency_info(NYC_API_POOL).limit == 1


def test_racing_ticks_are_serialized(local, tmp_path, api):
    # Both evaluations see the same idle state before either request is submitted.
    project = defs()
    publish(tmp_path / "data", DAY, "1001")
    schedule = next(s for s in project.schedules if s.name == "nyc311_incremental_schedule")
    sync, = evaluate(schedule, local).run_requests
    catchup, = tick(local).run_requests
    origin = RemoteRepositoryOrigin(RegisteredCodeLocationOrigin("local"), "test")
    queued = []
    for job_name, request in (("nyc311_incremental_job", sync), ("nyc311_silver_recovery_job", catchup)):
        job = project.resolve_job_def(job_name)
        assert WRITER_TAGS.items() <= job.run_tags.items()
        assert WRITER_TAGS.items() <= request.tags.items()
        queued.append(local.create_run_for_job(
            job, tags=request.tags, status=dg.DagsterRunStatus.QUEUED,
            remote_job_origin=origin.get_job_origin(job.name),
        ))
    assert "writer" in evaluate(schedule, local).skip_message
    assert "writer" in tick(local).skip_message

    # Use the pinned daemon's admission logic without launching a worker.
    daemon = QueuedRunCoordinatorDaemon(interval_seconds=1)

    def admitted():
        return daemon._get_runs_to_dequeue(local, local.get_concurrency_config(), None)

    first, = admitted()
    local.report_dagster_event(
        dg.DagsterEvent(event_type_value=dg.DagsterEventType.PIPELINE_STARTING.value,
                        job_name=first.job_name),
        run_id=first.run_id,
    )
    assert not admitted()
    local.report_run_failed(first)
    second, = admitted()
    assert {first.run_id, second.run_id} == {run.run_id for run in queued}
    api.assert_not_called()


def test_direct_silver_waits_for_writer_and_recovers(local, tmp_path, api):
    root = tmp_path / "data"
    publish(root, DAY, "1001")
    project = defs()
    storage = local.event_log_storage
    holder = str(uuid4())
    assert storage.claim_concurrency_slot(SILVER_POOL, holder, SILVER, 0).is_claimed

    def release_after_contention():
        try:
            deadline = monotonic() + 20
            while monotonic() < deadline:
                info = storage.get_concurrency_info(SILVER_POOL)
                if any(step.run_id != holder for step in info.pending_steps):
                    assert len(info.claimed_slots) == 1
                    assert not (root / "silver").exists()
                    return True
                sleep(0.05)
            return False
        finally:
            storage.free_concurrency_slot_for_step(holder, SILVER)

    with ThreadPoolExecutor(max_workers=1) as executor:
        waiting = executor.submit(release_after_contention)
        run = dg.materialize(list(project.assets), resources=project.resources,
                             selection=[SILVER], instance=local)
        assert waiting.result() and run.success
    info = storage.get_concurrency_info(SILVER_POOL)
    assert not info.pending_steps and not info.claimed_slots
    job = project.resolve_job_def("nyc311_silver_recovery_job")
    replay = job.execute_in_process(instance=local)
    assert WRITER_TAGS.items() <= replay.dagster_run.tags.items()
    assert replay.asset_materializations_for_node(SILVER)[0].metadata["processed_observations"].value == 0
    api.assert_not_called()


def test_backfill_between_runs_blocks_both_triggers(local, monkeypatch):
    monkeypatch.setattr(dg.DagsterInstance, "get_backfills", lambda *_a, **_kw: [object()])
    schedule = next(s for s in defs().schedules if s.name == "nyc311_incremental_schedule")
    assert "Backfill" in evaluate(schedule, local).skip_message
    assert "Backfill" in tick(local).skip_message
