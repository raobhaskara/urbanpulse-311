"""OSS backfill plan, GraphQL contract and native dependency scheduling, all offline."""

import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import dagster as dg
import duckdb
import httpx
from httpx import Client
import pyarrow as pa
import pytest

from urbanpulse_311 import backfill as bf
from urbanpulse_311.contracts.bronze import SCHEMA, SOURCE_FIELDS
from urbanpulse_311.definitions import defs
from urbanpulse_311.storage.silver import Batch, apply_batch, initialize

NOW = datetime(2026, 12, 21, 5, tzinfo=UTC)


def test_initial_calendar():
    keys = bf.completed_days(NOW)
    assert len(keys) == len(set(keys)) == 90
    assert keys[0] == "2026-09-22" and keys[-1] == "2026-12-20"
    assert bf.completed_days(datetime(2026, 12, 21, 4, 59, tzinfo=UTC))[-1] == "2026-12-19"
    assert bf.completed_days(datetime(2026, 3, 9, 4, tzinfo=UTC))[-1] == "2026-03-08"
    with pytest.raises(ValueError):
        bf.completed_days(datetime(2020, 1, 2, tzinfo=UTC))


def test_later_month_and_leap_year():
    keys = bf.completed_days(NOW, "2025-11")
    assert (len(keys), keys[0], keys[-1]) == (30, "2025-11-01", "2025-11-30")
    assert len(bf.completed_days(NOW, "2024-02")) == 29
    assert len(bf.completed_days(NOW, "2020-01")) == 31


@pytest.mark.parametrize("month", ["2026-12", "2027-01", "2019-12", "2025-1", "2025-13", ""])
def test_invalid_or_partial_month(month):
    with pytest.raises(ValueError):
        bf.completed_days(NOW, month)


def test_cli_preview_has_no_network(monkeypatch, capsys):
    monkeypatch.setattr("sys.argv", ["backfill", "--month", "2025-11"])
    monkeypatch.setattr(bf, "launch", lambda *args: pytest.fail("unexpected submission"))
    bf.main()
    assert "30 immutable daily Bronze runs followed by one Silver run" in capsys.readouterr().out


def submit(keys, slots=1, silver_active=0):
    # Validate against the pinned OSS GraphQL schema without starting a server.
    from dagster_graphql.schema import create_schema
    from graphql import parse, validate

    schema = create_schema().graphql_schema
    payloads = []

    def respond(request):
        body = json.loads(request.content)
        assert not validate(schema, parse(body["query"]))
        if body["query"] == bf.PREFLIGHT:
            data = {
                "assetNodes": [{"assetKey": key} for key in body["variables"]["assets"]],
                "instance": {"poolConfig": {"poolGranularity": "op"}, "silverLimit": {
                    "slotCount": 1, "activeSlotCount": silver_active, "pendingStepCount": 0,
                }, "concurrencyLimit": {
                    "slotCount": slots, "activeSlotCount": 0, "pendingStepCount": 0,
                }},
            }
        else:
            assert body["query"] == bf.LAUNCH
            payloads.append(body["variables"]["params"])
            data = {"launchPartitionBackfill": {
                "__typename": "LaunchBackfillSuccess", "backfillId": "test-id",
            }}
        return httpx.Response(200, json={"data": data})

    with Client(transport=httpx.MockTransport(respond)) as client:
        assert bf.launch(client, keys) == "test-id"
    params, = payloads
    assert params["partitionNames"] == keys
    assert params["assetSelection"] == [{"path": [bf.BRONZE]}, {"path": [bf.SILVER]}]
    assert params["runConfigData"] == {}
    return params


def test_pool_guard():
    with pytest.raises(RuntimeError, match="idle"):
        submit(bf.completed_days(NOW), slots=2)
    with pytest.raises(RuntimeError, match="silverLimit"):
        submit(bf.completed_days(NOW), silver_active=1)


@pytest.mark.parametrize("failed_day", [False, True])
def test_native_backfill(tmp_path: Path, monkeypatch, api: Mock, published: dict, failed_day: bool):
    # Only this scheduling test uses internals of the locked Dagster release.
    from dagster._core.asset_graph_view.asset_graph_view import AssetGraphView
    from dagster._core.definitions.assets.graph.remote_asset_graph import RemoteWorkspaceAssetGraph
    from dagster._core.definitions.temporal_context import TemporalContext
    from dagster._core.execution.asset_backfill import (
        AssetBackfillData, execute_asset_backfill_iteration_inner,
        _get_requested_asset_graph_subset_from_run_requests,
    )
    from dagster._core.test_utils import mock_workspace_from_repos

    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path / "data"))
    project = defs()
    graph = RemoteWorkspaceAssetGraph.build(mock_workspace_from_repos([project.get_repository_def()]))
    keys = bf.completed_days(NOW, "2025-11")[:2]
    database = tmp_path / "data/silver/nyc311.duckdb"
    database.parent.mkdir(parents=True)
    incoming = pa.Table.from_pylist([{
        "unique_key": "1001", "created_date": "2025-11-01T12:00:00",
        "status": "Closed", ":updated_at": "2026-12-18T02:00:00Z",
    }], schema=pa.schema([SCHEMA.field(f) for f in SOURCE_FIELDS]))
    with duckdb.connect(str(database)) as db:
        initialize(db)
        apply_batch(db, Batch(str(uuid4()), "incremental", "a" * 64, incoming), "previous")
    params = submit(keys)
    config = params["runConfigData"]
    start = datetime.now(UTC)
    with dg.DagsterInstance.local_temp(str(tmp_path)) as instance:
        for window in (bf.completed_days(NOW), bf.completed_days(NOW, "2025-11")):
            planned = AssetBackfillData.from_asset_partitions(
                graph, window, [dg.AssetKey(bf.BRONZE), dg.AssetKey(bf.SILVER)],
                instance, start.timestamp(), False,
            ).target_subset
            assert set(planned.partitions_subsets_by_asset_key[dg.AssetKey(bf.BRONZE)]
                       .get_partition_keys()) == set(window)
            assert planned.non_partitioned_asset_keys == {dg.AssetKey(bf.SILVER)}
        data = AssetBackfillData.from_asset_partitions(
            graph, keys, [dg.AssetKey(x["path"]) for x in params["assetSelection"]],
            instance, start.timestamp(), False,
        )

        def tick():
            nonlocal data
            view = AssetGraphView(
                temporal_context=TemporalContext(
                    effective_dt=datetime.now(UTC),
                    last_event_id=instance.event_log_storage.get_maximum_record_id(),
                ), instance=instance, asset_graph=graph,
            )
            result = execute_asset_backfill_iteration_inner(
                "test-id", data, view, start.timestamp(), logging.getLogger(__name__), config,
            )
            requests = result.run_requests
            data = result.backfill_data.replace_requested_subset(
                data.requested_subset | _get_requested_asset_graph_subset_from_run_requests(requests, view)
            )
            return requests

        requests = tick()
        assert len(requests) == 2
        for i, request in enumerate(requests):
            assert set(request.asset_selection) == {dg.AssetKey(bf.BRONZE)}
            key = request.tags["dagster/asset_partition_range_start"]
            assert key == request.tags["dagster/asset_partition_range_end"] and key in keys
            row = {"unique_key": "1001" if key == keys[0] else "1002",
                   "created_date": key + "T12:00:00", "status": "In Progress",
                   ":updated_at": "2025-11-18T00:00:00Z"}
            fail = failed_day and i == 1
            count = [{"n": "0" if fail else "1"}]
            api.side_effect = [httpx.Response(200, json=x) for x in
                               (published, count, [row], count, published)]
            result = dg.materialize(
                list(project.assets), resources=project.resources, instance=instance,
                selection=[bf.BRONZE], partition_key=key, run_config=request.run_config,
                raise_on_error=not fail,
                tags={"dagster/backfill": "test-id"},
            )
            if fail:
                assert not result.success and not tick()
                with duckdb.connect(str(database)) as db:
                    assert db.execute("SELECT count(*) FROM silver_processed_observations").fetchone() == (1,)
                return
            assert result.success
            if i == 0:
                assert not tick()
        silver, = tick()
        assert set(silver.asset_selection) == {dg.AssetKey(bf.SILVER)}
        result = dg.materialize(
            list(project.assets), resources=project.resources, selection=[bf.SILVER],
            run_config=silver.run_config, instance=instance, tags={"dagster/backfill": "test-id"},
        )
        assert result.success and not tick()
        assert api.call_count == 10
        with duckdb.connect(str(database)) as db:
            assert db.execute(
                "SELECT unique_key, status FROM silver_311_current ORDER BY unique_key"
            ).fetchall() == [("1001", "Closed"), ("1002", "In Progress")]
            assert db.execute("SELECT count(*) FROM silver_processed_observations").fetchone() == (3,)
