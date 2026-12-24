"""Isolated evaluations of the registered catch-up sensor."""

from datetime import timedelta

import dagster as dg
import duckdb
import pytest

from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.definitions import defs
from urbanpulse_311.storage.observations import ObservationStore
from urbanpulse_311.storage.silver import SilverConflict, apply_batch
from tests.test_silver import DAY, batch, execute, publish, publish_changes, row


@pytest.fixture
def local(tmp_path, monkeypatch):
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    monkeypatch.delenv("NYC311_INCREMENTAL_MAINTENANCE", raising=False)
    (tmp_path / "instance").mkdir()
    with dg.DagsterInstance.local_temp(str(tmp_path / "instance")) as instance:
        yield instance


def tick(instance):
    project = defs()
    sensor = project.get_repository_def().get_sensor_def("nyc311_silver_catchup_sensor")
    resources = {"bronze_parquet": project.resources["bronze_parquet"]}
    with dg.build_sensor_context(instance=instance, resources=resources) as context:
        return sensor.evaluate_tick(context)


def test_idle_and_pending_intent(local, tmp_path, api):
    assert "No pending" in tick(local).skip_message
    assert not any((tmp_path / name).exists() for name in ("control", "silver", "bronze"))
    publish(tmp_path, DAY, "1001")
    folder = ObservationStore(tmp_path).root / "incremental"
    folder.mkdir()
    (folder / "pending.json").write_text("{}")
    assert "pending incremental" in tick(local).skip_message
    api.assert_not_called()


def test_mixed_replay_and_late_daily(local, tmp_path, api, published):
    publish(tmp_path, DAY, "1001")
    publish(tmp_path, DAY, "1001", closed=True)
    publish_changes(tmp_path, api, published, [row("1002")])
    ledger = tmp_path / "control/nyc311.sqlite"
    before = ledger.read_bytes()
    first, = tick(local).run_requests
    again, = tick(local).run_requests
    assert first.run_key == again.run_key
    assert first.tags["urbanpulse/pending_count"] == "2"
    assert not (tmp_path / "silver").exists()
    assert execute(tmp_path)["processed_observations"] == 2
    assert "No pending" in tick(local).skip_message
    publish(tmp_path, DAY - timedelta(days=1), "1003")
    later, = tick(local).run_requests
    assert later.run_key != first.run_key and later.tags["urbanpulse/pending_count"] == "1"
    assert ledger.read_bytes() == before
    api.assert_not_called()


def test_conflict_and_busy_db(local, tmp_path, api):
    publish(tmp_path, DAY, "1001")
    database = execute(tmp_path)["database"]
    with duckdb.connect(database) as db:
        assert "busy" in tick(local).skip_message
        with pytest.raises(SilverConflict):
            apply_batch(db, batch(row(status="Closed")), "test")
    publish(tmp_path, DAY - timedelta(days=1), "1002")
    assert "conflict" in tick(local).skip_message
    api.assert_not_called()


def test_receipt_mismatch(local, tmp_path, api):
    publish(tmp_path, DAY, "1001")
    with duckdb.connect(execute(tmp_path)["database"]) as db:
        db.execute("UPDATE silver_processed_observations SET manifest_sha256 = repeat('0', 64)")
    with pytest.raises(ContractError, match="disagree"):
        tick(local)
    api.assert_not_called()


def test_maintenance_and_backfill(local, monkeypatch):
    monkeypatch.setenv("NYC311_INCREMENTAL_MAINTENANCE", "true")
    assert "maintenance" in tick(local).skip_message
    monkeypatch.delenv("NYC311_INCREMENTAL_MAINTENANCE")
    monkeypatch.setattr(dg.DagsterInstance, "get_backfills", lambda *_a, **_kw: [object()])
    assert "Backfill" in tick(local).skip_message


@pytest.mark.parametrize("status", [dg.DagsterRunStatus.STARTED, dg.DagsterRunStatus.FAILURE])
def test_active_or_failed_recovery(local, tmp_path, status):
    publish(tmp_path, DAY, "1001")
    local.create_run_for_job(defs().resolve_job_def("nyc311_silver_recovery_job"), status=status)
    reason = "writer" if status == dg.DagsterRunStatus.STARTED else "manually"
    assert reason in tick(local).skip_message
    publish(tmp_path, DAY - timedelta(days=1), "1002")
    assert reason in tick(local).skip_message
