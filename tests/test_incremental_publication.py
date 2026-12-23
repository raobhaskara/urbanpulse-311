"""Exercise the registered asset against an isolated runtime and synthetic NYC responses."""

import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from uuid import uuid4

import dagster as dg
import httpx
import pyarrow.parquet as pq
import pytest

from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.definitions import defs
from urbanpulse_311.resources.socrata import SocrataResource
from urbanpulse_311.storage.checkpoints import Checkpoints
from urbanpulse_311.storage.incremental import publish_updates
from urbanpulse_311.storage.observations import ObservationStore

KEY = "nyc311_bronze_incremental"
FLOOR = datetime(2026, 12, 15, tzinfo=UTC)
ROW = {"unique_key": "001", "created_date": "2020-05-01T00:00:00",
       ":updated_at": "2026-12-20T10:00:00.123Z"}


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

    def launch():
        return dg.materialize(list(project.assets), resources=project.resources, selection=[KEY])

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
    assert doc["part_sha256"] == sha256(part.read_bytes()).hexdigest()
    plan = Checkpoints(tmp_path, None).plan()
    assert plan.watermark == datetime.fromisoformat(ROW[":updated_at"])
    api.reset_mock()
    api.side_effect = [httpx.Response(200, json=published)]
    skipped = launch().asset_materializations_for_node(KEY)[0].metadata
    assert skipped["status"].value == "skipped"
    assert skipped["data_pages"].value == skipped["dagster/row_count"].value == 0
    assert api.call_count == 1 and "/api/views/" in api.call_args.args[0].url.path
    assert Checkpoints(tmp_path, None).plan() == plan
    api.reset_mock()
    changed = dict(published, rowsUpdatedAt=published["rowsUpdatedAt"] + 1)
    api.side_effect = [httpx.Response(200, json=x) for x in (changed, [], changed)]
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

    def fail(*args):
        if fault == "after":
            real(*args)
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
            result = publish_updates(store, resource, str(uuid4()), FLOOR)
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


@pytest.mark.parametrize("reason", ["force", "expired", "changed"])
def test_rescan_existing_publication(tmp_path, api, published, monkeypatch, reason):
    store = ObservationStore(tmp_path)
    with SocrataResource().process_config_and_initialize_cm() as resource:
        responses(api, published)
        publish_updates(store, resource, str(uuid4()), FLOOR)
        if reason == "expired":
            class Tomorrow(datetime):
                @classmethod
                def now(cls, tz=None):
                    return datetime.now(tz) + timedelta(days=2)

            monkeypatch.setattr("urbanpulse_311.storage.incremental.datetime", Tomorrow)
        if reason == "changed":
            published = dict(published, rowsUpdatedAt=published["rowsUpdatedAt"] + 1)
        api.reset_mock()
        responses(api, published)
        result = publish_updates(store, resource, str(uuid4()), FLOOR, force_refresh=reason == "force")
        assert api.call_count == 5 and result["rows"] == 2
        assert Checkpoints(tmp_path, FLOOR).plan().generation == 2


def test_bad_second_page_discards_staging(tmp_path, api, published):
    store = ObservationStore(tmp_path)
    api.side_effect = [httpx.Response(200, json=x) for x in (published, [ROW], [ROW])]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises(ContractError):
            publish_updates(store, resource, str(uuid4()), FLOOR)
    assert not list((store.root / "incremental").iterdir())
    assert Checkpoints(tmp_path, FLOOR).plan().watermark is None
