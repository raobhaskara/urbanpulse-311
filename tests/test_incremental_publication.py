"""Exercise the registered asset against an isolated runtime and synthetic NYC responses."""

import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from uuid import UUID, uuid4

import dagster as dg
import httpx
import pyarrow.parquet as pq
import pytest

from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.contracts.observation import encode_observation
from urbanpulse_311.definitions import defs
from urbanpulse_311.resources.socrata import SocrataResource
from urbanpulse_311.storage.checkpoints import Checkpoints, committed_updates
from urbanpulse_311.storage.incremental import publish_updates, read_committed
from urbanpulse_311.storage.observations import ObservationStore

KEY = "nyc311_bronze_incremental"
FLOOR = datetime(2026, 12, 15, tzinfo=UTC)
ROW = {"unique_key": "001", "created_date": "2020-05-01T00:00:00",
       ":updated_at": "2026-12-20T10:00:00.123Z"}


@pytest.fixture(autouse=True)
def fixed_clock(monkeypatch):
    class Fixed(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 29, 18, 45, tzinfo=UTC)

    monkeypatch.setattr("urbanpulse_311.storage.incremental.datetime", Fixed)


def responses(api, published):
    api.side_effect = [httpx.Response(200, json=x) for x in (
        published, [ROW], [dict(ROW, unique_key="002")], [], published,
    )]


def test_registered_incremental_asset(tmp_path, monkeypatch, api, published):
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    monkeypatch.delenv("NYC311_INCREMENTAL_FLOOR_UTC", raising=False)
    from urbanpulse_311.storage import checkpoints

    today = datetime(2026, 12, 29, 18, 45, tzinfo=UTC)
    monkeypatch.setattr(checkpoints, "_utc_now", lambda: today)
    project = defs()

    def launch(**config):
        return dg.materialize(
            list(project.assets), resources=project.resources, selection=[KEY],
            run_config={"ops": {KEY: {"config": config}}},
        )

    responses(api, published)
    run = launch()
    meta = run.asset_materializations_for_node(KEY)[0].metadata
    assert meta["dagster/row_count"].value == 2
    assert meta["status"].value == "published"
    assert meta["timestamp_ties"].value == 1
    assert meta["start"].value == FLOOR.isoformat()
    assert meta["lookback_minutes"].value == 60
    assert meta["page_size"].value == 1000
    folder = ObservationStore(tmp_path).root / "incremental"
    part = folder / run.run_id / "part-00000.parquet"
    assert pq.read_table(part)["unique_key"].to_pylist() == ["001", "002"]
    doc = json.loads((part.parent / "manifest.json").read_bytes())
    assert doc["manifest_version"] == 2
    assert doc["end_utc"] == meta["end_utc"].value
    assert doc["part_sha256"] == sha256(part.read_bytes()).hexdigest()
    plan = Checkpoints(tmp_path, None).plan()
    assert plan.watermark == datetime.fromisoformat(ROW[":updated_at"])
    api.reset_mock()
    api.side_effect = [httpx.Response(200, json=published)]
    skipped = launch(allow_publication_skip=True).asset_materializations_for_node(KEY)[0].metadata
    assert skipped["status"].value == "skipped"
    assert skipped["data_pages"].value == skipped["dagster/row_count"].value == 0
    assert api.call_count == 1 and "/api/views/" in api.call_args.args[0].url.path
    assert Checkpoints(tmp_path, None).plan() == plan
    api.reset_mock()
    # Same marker, default configuration must still fetch a data page.
    api.side_effect = [httpx.Response(200, json=x) for x in (published, [], published)]
    today = datetime(2027, 1, 25, tzinfo=UTC)
    empty = launch()
    assert empty.asset_materializations_for_node(KEY)[0].metadata["status"].value == "empty"
    assert "09:00:00.123000Z" in api.call_args_list[1].args[0].url.params["$where"]
    assert Checkpoints(tmp_path, None).plan() == plan
    assert list(folder.iterdir()) == [part.parent]


@pytest.mark.parametrize("fault", ["before", "after", "corrupt"])
def test_checkpoint_recovery(tmp_path, api, published, monkeypatch, fault):
    store = ObservationStore(tmp_path)
    responses(api, published)
    real = Checkpoints.commit_verified

    def fail(*args, **kwargs):
        if fault == "after":
            real(*args, **kwargs)
        raise RuntimeError("injected")

    oid = str(uuid4())
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with monkeypatch.context() as patch:
            patch.setattr(Checkpoints, "commit_verified", fail)
            with pytest.raises(RuntimeError, match="injected"):
                publish_updates(store, resource, oid, FLOOR)
        folder = store.root / "incremental"
        assert (folder / "pending.json").exists()
        api.reset_mock()
        if fault == "corrupt":
            (folder / oid / "part-00000.parquet").write_bytes(b"bad")
            with pytest.raises(ContractError):
                publish_updates(store, resource, str(uuid4()), FLOOR)
            assert Checkpoints(tmp_path, FLOOR).plan().generation == 0
        else:
            class Later(datetime):
                @classmethod
                def now(cls, tz=None):
                    return datetime(2027, 1, 2, tzinfo=UTC)

            monkeypatch.setattr("urbanpulse_311.storage.incremental.datetime", Later)
            result = publish_updates(store, resource, str(uuid4()), FLOOR)
            commit, = committed_updates(store)
            assert commit.end == datetime(2026, 12, 29, 18, 45, tzinfo=UTC)
            assert result["end_utc"] == commit.end.isoformat()
            assert result["recovered"] and result["observation_id"] == oid
            assert Checkpoints(tmp_path, FLOOR).plan().generation == 1
            assert not (folder / "pending.json").exists()
        api.assert_not_called()


def test_ready_directory_recovery(tmp_path, api, published, monkeypatch):
    store = ObservationStore(tmp_path)
    responses(api, published)
    oid = str(uuid4())
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with monkeypatch.context() as patch:
            def stop(*args):
                raise RuntimeError("before rename")

            patch.setattr("urbanpulse_311.storage.incremental._finish", stop)
            with pytest.raises(RuntimeError, match="before rename"):
                publish_updates(store, resource, oid, FLOOR)
        api.reset_mock()
        result = publish_updates(store, resource, str(uuid4()), FLOOR)
        assert result["observation_id"] == oid and result["recovered"]
        api.assert_not_called()


@pytest.mark.parametrize("reason", ["default", "force", "expired", "changed"])
def test_rescan_existing_publication(tmp_path, api, published, monkeypatch, reason):
    store = ObservationStore(tmp_path)
    with SocrataResource().process_config_and_initialize_cm() as resource:
        responses(api, published)
        publish_updates(store, resource, str(uuid4()), FLOOR)
        if reason == "expired":
            class Tomorrow(datetime):
                @classmethod
                def now(cls, tz=None):
                    return datetime(2027, 1, 1, tzinfo=UTC)

            monkeypatch.setattr("urbanpulse_311.storage.incremental.datetime", Tomorrow)
        if reason == "changed":
            published = dict(published, rowsUpdatedAt=published["rowsUpdatedAt"] + 1)
        api.reset_mock()
        responses(api, published)
        options = {} if reason == "default" else {"allow_publication_skip": True}
        result = publish_updates(
            store, resource, str(uuid4()), FLOOR, force_refresh=reason == "force", **options,
        )
        assert api.call_count == 5 and result["rows"] == 2
        assert Checkpoints(tmp_path, FLOOR).plan().generation == 2


@pytest.mark.parametrize("allow_skip", [False, True])
@pytest.mark.parametrize(("damage", "error"), [
    ("manifest.json", "manifest checksum"),
    ("part-00000.parquet", "Parquet checksum"),
    ("ledger", "checkpoint chain"),
])
def test_force_refresh_validates_before_http(tmp_path, api, published, allow_skip, damage, error):
    store = ObservationStore(tmp_path)
    ledger = Checkpoints(tmp_path, FLOOR)
    folder = store.root / "incremental"
    with SocrataResource().process_config_and_initialize_cm() as resource:
        for _ in range(2):
            responses(api, published)
            latest = str(uuid4())
            publish_updates(store, resource, latest, FLOOR)
        before = ledger.plan()
        if damage == "ledger":
            # Break the predecessor while leaving the latest generation intact.
            with closing(sqlite3.connect(ledger.path)) as db, db:
                db.execute("UPDATE incremental_commits SET start_utc = 'invalid' WHERE generation = 1")
        else:
            (folder / latest / damage).write_bytes(b"damaged")
        entries = set(folder.iterdir())
        api.reset_mock()
        with pytest.raises(ContractError, match=error):
            publish_updates(
                store, resource, str(uuid4()), FLOOR,
                force_refresh=True, allow_publication_skip=allow_skip,
            )
        api.assert_not_called()
        assert ledger.plan() == before
        assert set(folder.iterdir()) == entries


def test_upgrade_and_replay_mixed_generations(tmp_path, api, published):
    store = ObservationStore(tmp_path)
    ledger = Checkpoints(tmp_path, FLOOR)
    oid = str(uuid4())
    with SocrataResource().process_config_and_initialize_cm() as resource:
        responses(api, published)
        publish_updates(store, resource, oid, FLOOR)
        # Reconstruct the exact legacy shape in the isolated test root.
        path = store.root / "incremental" / oid / "manifest.json"
        doc = json.loads(path.read_bytes())
        del doc["end_utc"]
        doc["manifest_version"] = 1
        raw = encode_observation(doc)
        path.write_bytes(raw)
        with closing(sqlite3.connect(ledger.path)) as db, db:
            db.execute("ALTER TABLE incremental_commits DROP COLUMN end_utc")
            db.execute("PRAGMA user_version=0")
            db.execute("UPDATE incremental_commits SET manifest_sha256=?", (sha256(raw).hexdigest(),))
        legacy, = committed_updates(store)
        assert legacy.end is None and read_committed(store, legacy).num_rows == 2
        responses(api, published)
        publish_updates(store, resource, str(uuid4()), FLOOR)
    first, second = committed_updates(store)
    assert first == legacy and path.read_bytes() == raw
    assert second.end == datetime(2026, 12, 29, 18, 45, tzinfo=UTC)
    assert read_committed(store, second).num_rows == 2
    args = (second.scan, UUID(second.observation_id), second.manifest_sha256, second.source_max)
    ledger.commit_verified(*args, end=second.end)
    with pytest.raises(ContractError, match="Conflicting"):
        ledger.commit_verified(*args, end=second.end + timedelta(seconds=1))
    with pytest.raises(ContractError, match="upper bound"):
        ledger.commit_verified(*args, end=second.source_max)
    assert ledger.plan().watermark == second.source_max < second.end


def test_bad_second_page_discards_staging(tmp_path, api, published):
    store = ObservationStore(tmp_path)
    api.side_effect = [httpx.Response(200, json=x) for x in (published, [ROW], [ROW])]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises(ContractError):
            publish_updates(store, resource, str(uuid4()), FLOOR)
    assert not list((store.root / "incremental").iterdir())
    assert Checkpoints(tmp_path, FLOOR).plan().watermark is None
