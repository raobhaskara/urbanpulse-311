"""Exercise Silver with synthetic daily and update-window observations."""

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import sqlite3

import dagster as dg
import duckdb
import httpx
import pyarrow as pa
import pytest

from urbanpulse_311.contracts.bronze import SCHEMA, SOURCE_FIELDS, Lineage, build_page
from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.definitions import defs
from urbanpulse_311.resources.socrata import SocrataResource
from urbanpulse_311.storage.checkpoints import Checkpoints
from urbanpulse_311.storage.incremental import publish_updates
from urbanpulse_311.storage.observations import ObservationStore
from urbanpulse_311.storage.silver import Batch, apply_batch, initialize

KEY = "nyc311_silver_requests_current"
DAY = date(2024, 12, 7)


def row(key="1001", status="In Progress", updated=8, day=DAY):
    return {"unique_key": key, "created_date": f"{day}T04:00:00", "status": status,
            ":updated_at": f"2024-12-{updated:02}T02:30:00.123Z"}


def batch(*rows, kind="incremental"):
    table = pa.Table.from_pylist(list(rows), schema=pa.schema([SCHEMA.field(f) for f in SOURCE_FIELDS]))
    return Batch(str(uuid4()), kind, "a" * 64, table)


@pytest.fixture
def db(tmp_path):
    with duckdb.connect(str(tmp_path / "test.duckdb")) as conn:
        initialize(conn)
        yield conn


def test_initial_then_incremental_and_late_history(db):
    first = batch(row(), kind="daily")
    assert apply_batch(db, first, "initial")["inserted"] == 1
    assert apply_batch(db, first, "again") is None
    next_batch = batch(row(status="Closed", updated=20), row("01001", "Open", 20))
    result = apply_batch(db, next_batch, "change")
    assert result["updated"] == result["inserted"] == 1
    late = batch(row(), row("2000"), kind="daily")
    result = apply_batch(db, late, "late")
    assert result["stale"] == result["inserted"] == 1
    assert db.execute("""
        SELECT status, created_date, last_observation_id FROM silver_311_current
        WHERE unique_key = '1001'
    """).fetchone() == ("Closed", "2024-12-07T04:00:00", next_batch.observation_id)
    for table in ("silver_311_current", "silver_processed_observations"):
        assert db.execute(f"SELECT count(*) FROM {table}").fetchone() == (3,)


def test_refresh_duplicate_empty_and_null_distinction(db):
    apply_batch(db, batch(row()), "first")
    assert apply_batch(db, batch(row(updated=10)), "refresh")["refreshed"] == 1
    assert apply_batch(db, batch(row(updated=10)), "duplicate")["unchanged"] == 1
    changed = row(updated=12) | {"descriptor": ""}
    assert apply_batch(db, batch(changed), "change")["updated"] == 1
    assert apply_batch(db, batch(), "empty")["rows_read"] == 0
    assert db.execute("SELECT count(*) FROM silver_311_current").fetchone() == (1,)


def test_conflict_and_changed_manifest_fail_closed(db):
    first = batch(row())
    apply_batch(db, first, "first")
    with pytest.raises(ContractError, match="version conflict"):
        apply_batch(db, batch(row(status="Closed"), row("new")), "conflict")
    with pytest.raises(ContractError, match="identity conflict"):
        apply_batch(db, Batch(first.observation_id, first.kind, "b" * 64, first.table), "corrupt")
    with pytest.raises(ContractError, match="Duplicate"):
        apply_batch(db, batch(row(), row()), "duplicate")
    assert db.execute("SELECT status FROM silver_311_current").fetchall() == [("In Progress",)]
    assert db.execute("SELECT count(*) FROM silver_processed_observations").fetchone() == (1,)


def test_receipt_failure_rolls_back_merge(db):
    incoming = batch(row())
    # Simulate failure after writing current state, at the ledger insert.
    db.execute("ALTER TABLE silver_processed_observations ADD COLUMN fault INTEGER")
    with pytest.raises(duckdb.Error):
        apply_batch(db, incoming, "failed")
    assert db.execute("SELECT count(*) FROM silver_311_current").fetchone() == (0,)
    db.execute("ALTER TABLE silver_processed_observations DROP COLUMN fault")
    assert apply_batch(db, incoming, "retry")["inserted"] == 1


def publish(root: Path, day: date, key: str) -> None:
    run = str(uuid4())
    lineage = Lineage(day, day + timedelta(days=1), datetime(2024, 12, 10, tzinfo=UTC), run)
    table = pa.Table.from_batches([build_page([row(key, day=day)], lineage).batch])
    with ObservationStore(root).reserve(day, run) as reservation:
        reservation.publish(
            table, lineage, 12, {"origin": "live", "marker_before": 12, "marker_after": 12,
                                "page_count": 1, "query_sha256": "b" * 64},
            expected_rows=1, final_count=1,
        )


def execute(root: Path, *, fail=False):
    project = defs()
    run = dg.materialize(
        list(project.assets), resources=project.resources, selection=[KEY],
        run_config={"resources": {"bronze_parquet": {"config": {
            "data_root": str(root),
        }}}}, raise_on_error=not fail,
    )
    if fail:
        assert not run.success
        return
    event, = run.asset_materializations_for_node(KEY)
    return {key: value.value for key, value in event.metadata.items()}


def test_silver_asset_discovers_later_backfills_and_skips_replays(tmp_path: Path, api: Mock):
    publish(tmp_path, DAY, "1001")
    assert execute(tmp_path)["inserted"] == 1
    assert execute(tmp_path)["skipped_observations"] == 1
    publish(tmp_path, DAY - timedelta(days=1), "1002")
    metrics = execute(tmp_path)
    assert metrics["dagster/row_count"] == 2
    assert metrics["processed_observations"] == metrics["skipped_observations"] == 1
    api.assert_not_called()


def test_silver_requires_promoted_data(tmp_path: Path, api: Mock):
    execute(tmp_path, fail=True)
    assert not (tmp_path / "silver").exists()
    api.assert_not_called()


def test_daily_then_incremental_then_repeated_daily(tmp_path: Path, api: Mock):
    publish(tmp_path, DAY, "1001")
    first = execute(tmp_path)
    update = batch(row(status="Closed", updated=20))
    with duckdb.connect(first["database"]) as db:
        assert apply_batch(db, update, "synthetic-change")["updated"] == 1
    publish(tmp_path, DAY, "1001")
    metrics = execute(tmp_path)
    assert metrics["stale"] == 1
    with duckdb.connect(first["database"]) as db:
        assert apply_batch(db, update, "replay") is None
        assert db.execute("""
            SELECT unique_key, status, last_observation_id FROM silver_311_current
        """).fetchall() == [("1001", "Closed", update.observation_id)]
        assert db.execute("SELECT count(*) FROM silver_processed_observations").fetchone() == (3,)
    api.assert_not_called()


FLOOR = datetime(2024, 12, 7, tzinfo=UTC)


def publish_changes(root, api, published, rows):
    api.side_effect = [httpx.Response(200, json=x) for x in (published, rows, [], published)]
    oid = str(uuid4())
    with SocrataResource().process_config_and_initialize_cm() as resource:
        publish_updates(ObservationStore(root), resource, oid, FLOOR, force_refresh=True)
    api.reset_mock()
    return root / "bronze" / "erm2-nwe9" / "incremental" / oid


def test_daily_then_ledger_in_order_and_late_history(tmp_path, api, published):
    publish(tmp_path, DAY, "1001")
    publish_changes(tmp_path, api, published, [row(status="Assigned", updated=12)])
    newest = publish_changes(tmp_path, api, published, [
        row(status="Closed", updated=20), row("1002", updated=20),
    ])
    checkpoint = Checkpoints(tmp_path, FLOOR).plan()
    result = execute(tmp_path)
    assert result["processed_daily"] == 1 and result["processed_incremental"] == 2
    assert result["inserted"] == result["updated"] == 2
    publish(tmp_path, DAY, "1001")
    publish(tmp_path, DAY - timedelta(days=1), "1003")
    later = execute(tmp_path)
    assert later["stale"] == later["inserted"] == 1
    assert later["skipped_observations"] == 2
    assert Checkpoints(tmp_path, FLOOR).plan() == checkpoint
    with duckdb.connect(result["database"]) as db:
        assert db.execute("SELECT status, last_observation_id FROM silver_311_current "
                          "WHERE unique_key='1001'").fetchone() == ("Closed", newest.name)
        assert db.execute("SELECT count(*) FROM silver_processed_observations").fetchone() == (5,)
    api.assert_not_called()


def test_incremental_only_recovery_and_receipt_skip(tmp_path, api, published, monkeypatch):
    publish_changes(tmp_path, api, published, [row()])
    part = publish_changes(tmp_path, api, published, [row(status="Closed", updated=20)]) / "part-00000.parquet"
    original = part.read_bytes()
    part.write_bytes(b"corrupt")
    execute(tmp_path, fail=True)
    with duckdb.connect(str(tmp_path / "silver/nyc311.duckdb")) as db:
        assert db.execute("SELECT status FROM silver_311_current").fetchall() == [("In Progress",)]
        assert db.execute("SELECT count(*) FROM silver_processed_observations").fetchone() == (1,)
    part.write_bytes(original)
    recovered = execute(tmp_path)
    assert recovered["updated"] == recovered["skipped_observations"] == 1
    monkeypatch.setattr("urbanpulse_311.assets.silver_requests.read_committed",
                        Mock(side_effect=AssertionError("reopened processed file")))
    assert execute(tmp_path)["skipped_observations"] == 2
    api.assert_not_called()


def test_uncommitted_incremental_ignored(tmp_path, api, published, monkeypatch):
    publish(tmp_path, DAY, "1001")
    with monkeypatch.context() as patch:
        patch.setattr(Checkpoints, "commit_verified", Mock(side_effect=RuntimeError("injected")))
        with pytest.raises(RuntimeError, match="injected"):
            publish_changes(tmp_path, api, published, [row(status="Closed", updated=20)])
    api.reset_mock()
    metrics = execute(tmp_path)
    assert metrics["processed_incremental"] == metrics["updated"] == 0
    assert metrics["processed_daily"] == 1
    api.assert_not_called()


def test_combined_incremental_and_silver(tmp_path, api, published):
    publish(tmp_path, DAY, "1001")
    project = defs()
    updates = "nyc311_bronze_incremental"
    api.side_effect = [httpx.Response(200, json=x) for x in (
        published, [row(status="Closed", updated=20)], [], published,
    )]
    result = dg.materialize(
        list(project.assets), resources=project.resources, selection=[updates, KEY],
        run_config={
            "resources": {"bronze_parquet": {"config": {
                "data_root": str(tmp_path),
            }}},
            "ops": {updates: {"config": {"floor_utc": FLOOR.isoformat()}}},
        },
    )
    assert api.call_count == 4
    assert not result.asset_materializations_for_node("nyc311_bronze_requests")
    meta = result.asset_materializations_for_node(KEY)[0].metadata
    assert meta["processed_daily"].value == meta["processed_incremental"].value == 1
    assert meta["updated"].value == 1
    with duckdb.connect(meta["database"].value) as db:
        assert db.execute("SELECT status FROM silver_311_current").fetchone() == ("Closed",)


def test_reject_changed_ledger_plan(tmp_path, api, published):
    publish_changes(tmp_path, api, published, [row()])
    with sqlite3.connect(Checkpoints(tmp_path, FLOOR).path) as db:
        db.execute("UPDATE incremental_commits SET lookback_minutes=5")
    db.close()
    execute(tmp_path, fail=True)
    with duckdb.connect(str(tmp_path / "silver/nyc311.duckdb")) as db:
        assert db.execute("SELECT count(*) FROM silver_processed_observations").fetchone() == (0,)
    api.assert_not_called()


def test_damaged_new_part_does_not_create_receipt(tmp_path: Path, api: Mock):
    publish(tmp_path, DAY, "1001")
    part, = tmp_path.rglob("part-00000.parquet")
    part.write_bytes(b"broken")
    execute(tmp_path, fail=True)
    with duckdb.connect(str(tmp_path / "silver" / "nyc311.duckdb")) as db:
        assert db.execute("SELECT count(*) FROM silver_processed_observations").fetchone() == (0,)
    api.assert_not_called()
