"""Run the registered manual jobs against synthetic NYC data and temporary storage."""

from datetime import date

import dagster as dg
import duckdb
import httpx
import pytest

from urbanpulse_311.definitions import defs
from urbanpulse_311.partitions import nyc311_daily_partitions
from urbanpulse_311.storage.checkpoints import committed_updates
from urbanpulse_311.storage.observations import ObservationStore

PROFILE = "nyc311_source_profile"
DAILY = "nyc311_bronze_requests"
UPDATES = "nyc311_bronze_incremental"
SILVER = "nyc311_silver_requests_current"
DAY = "2025-12-30"


@pytest.fixture
def jobs(tmp_path, monkeypatch):
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("NYC311_INCREMENTAL_FLOOR_UTC", "2025-12-29T00:00:00Z")
    project = defs()
    return {name: project.resolve_job_def(f"nyc311_{name}_job") for name in (
        "source_health", "historical", "incremental", "silver_recovery",
    )}


def respond(api, *payloads):
    api.side_effect = [httpx.Response(200, json=payload) for payload in payloads]


def test_job_boundaries(jobs):
    for workload, assets in {
        "source_health": {PROFILE}, "historical": {DAILY},
        "incremental": {UPDATES, SILVER}, "silver_recovery": {SILVER},
    }.items():
        job = jobs[workload]
        assert set(job.graph.node_names()) == assets
        assert job.tags["urbanpulse/workload"] == workload
        assert job.partitions_def == (nyc311_daily_partitions if workload == "historical" else None)


def test_health_only(jobs, api, published, sample_payload, tmp_path):
    respond(api, published, sample_payload)
    run = jobs["source_health"].execute_in_process()
    assert run.asset_materializations_for_node(PROFILE)
    assert api.call_count == 2
    assert not list(tmp_path.iterdir())


def test_historical_then_silver(jobs, api, published, sample_payload, tmp_path):
    count = [{"n": "1"}]
    respond(api, published, count, sample_payload, count, published)
    run = jobs["historical"].execute_in_process(partition_key=DAY)
    event, = run.asset_materializations_for_node(DAILY)
    assert event.partition == DAY
    store = ObservationStore(tmp_path)
    assert [day for day, _, _ in store.current_daily()] == [date.fromisoformat(DAY)]
    assert not (tmp_path / "silver").exists()
    api.reset_mock()
    silver = jobs["silver_recovery"].execute_in_process()
    assert silver.asset_materializations_for_node(SILVER)[0].metadata["inserted"].value == 1
    assert not (tmp_path / "control/nyc311.sqlite").exists()
    api.assert_not_called()


def test_history_requires_valid_day(jobs, api):
    job = jobs["historical"]
    with pytest.raises(dg.DagsterUnknownPartitionError):
        job.execute_in_process(partition_key="2019-12-31")
    run = job.execute_in_process(raise_on_error=False)
    assert not run.success
    api.assert_not_called()


def test_incremental_order_and_silver_replay(jobs, api, published, sample_payload, tmp_path):
    respond(api, published, sample_payload, [], published)
    run = jobs["incremental"].execute_in_process()
    assert [event.step_key for event in run.get_step_success_events()] == [UPDATES, SILVER]
    commit, = committed_updates(ObservationStore(tmp_path))
    api.reset_mock()
    replay = jobs["silver_recovery"].execute_in_process()
    meta = replay.asset_materializations_for_node(SILVER)[0].metadata
    assert meta["skipped_observations"].value == 1
    assert meta["processed_observations"].value == 0
    with duckdb.connect(meta["database"].value, read_only=True) as db:
        assert db.execute("SELECT observation_id FROM silver_processed_observations").fetchall() == [
            (commit.observation_id,)
        ]
    api.assert_not_called()


@pytest.mark.parametrize("empty", [False, True])
def test_incremental_bootstrap_failure(jobs, api, published, tmp_path, empty):
    if empty:
        respond(api, published, [], published)
    else:
        respond(api, {})
    run = jobs["incremental"].execute_in_process(raise_on_error=False)
    assert not run.success
    assert [event.step_key for event in run.get_step_failure_events()] == [SILVER if empty else UPDATES]
    assert bool(run.asset_materializations_for_node(UPDATES)) == empty
    assert not run.asset_materializations_for_node(SILVER)
    assert not committed_updates(ObservationStore(tmp_path))
    assert not (tmp_path / "silver").exists()
