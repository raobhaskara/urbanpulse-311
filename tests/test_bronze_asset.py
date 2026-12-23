"""Run the registered graph in process using synthetic HTTP and local storage."""

import json
from pathlib import Path
from unittest.mock import Mock

import dagster as dg
import httpx
import pyarrow.parquet as pq
import pytest

from urbanpulse_311.contracts.bronze import SCHEMA
from urbanpulse_311.contracts.observation import OBSERVATION_KEY, payload_sha256
from urbanpulse_311.definitions import defs
from urbanpulse_311.io_managers import parquet

KEY = "nyc311_bronze_requests"
# Use a completed historical day even when the test clock predates the live trial.
PAGES = json.loads(
    (Path(__file__).parent / "fixtures/bronze_pages.json").read_text().replace("2026-12", "2024-12")
)


@pytest.fixture
def target(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    return tmp_path / "bronze/erm2-nwe9/current/2024-12-11.json"


def run_graph(*, fail: bool = False) -> dg.ExecuteInProcessResult:
    project = defs()
    return dg.materialize(
        list(project.assets), resources=project.resources,
        selection=["nyc311_source_profile", KEY], partition_key="2024-12-11",
        run_config={"ops": {KEY: {"config": {"page_size": 2}}}},
        raise_on_error=not fail,
    )


@pytest.mark.parametrize("failure", [None, "publication", "extraction"])
def test_registered_graph(
    api: Mock, target: Path, published: dict, monkeypatch: pytest.MonkeyPatch,
    failure: str | None,
) -> None:
    count = [{"n": "0" if failure == "extraction" else "3"}]
    responses = iter([
        published, PAGES[0][:1], published, count,
        httpx.Response(429), *PAGES, count, published,
    ])
    lock = target.with_suffix(".lock")
    owners = []

    def respond(request: httpx.Request) -> httpx.Response:
        if api.call_count > 2:
            owners.append(json.loads(lock.read_text())["operation_id"])
        response = next(responses)
        return response if isinstance(response, httpx.Response) else httpx.Response(200, json=response)

    original = parquet.os.replace

    def publish(src: Path, dest: Path) -> None:
        if Path(dest) == target:
            owners.append(json.loads(lock.read_text())["operation_id"])
            if failure == "publication":
                raise PermissionError("simulated sharing violation")
        original(src, dest)

    monkeypatch.setattr(parquet.os, "replace", publish)
    api.side_effect = respond
    result = run_graph(fail=failure is not None)
    if failure:
        assert not result.success and not result.asset_materializations_for_node(KEY)
        assert len(owners) == (2 if failure == "extraction" else 8)
        assert not target.exists() and not lock.exists()
        return
    assert result.success and owners == [result.run_id] * 8
    assert not lock.exists()
    target = Path(result.asset_materializations_for_node(KEY)[0].metadata["parquet_path"].value)
    table = pq.read_table(target)
    assert table.num_rows == 3 and table["_dagster_run_id"].to_pylist() == [result.run_id] * 3
    event = result.asset_materializations_for_node(KEY)[0]
    assert event.partition == "2024-12-11"
    metadata = event.metadata
    assert metadata["partition_key"].value == event.partition
    assert metadata["source_window_start"].value == event.partition
    stored = json.loads(table.schema.metadata[OBSERVATION_KEY])
    assert stored["payload_sha256"] == metadata["payload_sha256"].value == payload_sha256(table)
    assert stored["source_publication_marker"] == published["rowsUpdatedAt"]
    assert metadata["is_empty"].value is False
    assert metadata["file_size_bytes"].value == target.stat().st_size
    assert metadata["dagster/row_count"].value == metadata["parquet_rows"].value == 3
    assert metadata["page_count"].value == 2
    assert metadata["schema_drift"].value["added"] == []
    assert metadata["http_attempts"].value == 7
    assert metadata["http_retries"].value == 1
    assert metadata["source_window_end_exclusive"].value == "2024-12-12"


@pytest.mark.parametrize("approved", ["2024-12-11", "2024-12-12"])
def test_empty_day_approval(api: Mock, target: Path, published: dict, approved: str) -> None:
    key = "2024-12-11"
    zero = [{"n": "0"}]
    api.side_effect = [httpx.Response(200, json=item) for item in (published, zero, zero, published)]
    project = defs()
    run = dg.materialize(
        list(project.assets), resources=project.resources, selection=[KEY], partition_key=key,
        run_config={"ops": {KEY: {"config": {"empty_approved_for": approved}}}},
        raise_on_error=approved == key,
    )
    if approved != key:
        assert not run.success and not target.exists()
        api.assert_not_called()
        return
    assert run.success and api.call_count == 4
    event = run.asset_materializations_for_node(KEY)[0]
    assert event.partition == key and event.metadata["is_empty"].value is True
    assert event.metadata["page_count"].value == event.metadata["parquet_rows"].value == 0
    with dg.build_input_context(asset_key=KEY, partition_key=key) as ctx:
        table = parquet.BronzeParquetIOManager().load_input(ctx)
    assert table.num_rows == 0 and table.schema.equals(SCHEMA)
    stored = json.loads(table.schema.metadata[OBSERVATION_KEY])
    assert stored["dagster_run_id"] == run.run_id and stored["partition_key"] == key
    assert stored["source_publication_marker"] == event.metadata["source_publication_marker"].value
    assert stored["payload_sha256"] == event.metadata["payload_sha256"].value == payload_sha256(table)
    assert stored["is_empty"] is True and not target.with_suffix(".lock").exists()


def test_bronze_independently_uses_partition(
    api: Mock, target: Path, published: dict,
) -> None:
    key = "2024-02-29"
    row = PAGES[0][0] | {"created_date": key + "T23:59:59"}
    count = [{"n": "1"}]
    api.side_effect = [
        httpx.Response(200, json=data)
        for data in (published, count, [row], count, published)
    ]
    project = defs()
    result = dg.materialize(
        list(project.assets), resources=project.resources, selection=[KEY], partition_key=key,
    )
    assert result.success and api.call_count == 5
    assert not result.asset_materializations_for_node("nyc311_source_profile")
    event = result.asset_materializations_for_node(KEY)[0]
    assert event.partition == key
    assert event.metadata["source_window_end_exclusive"].value == "2024-03-01"
    for call in api.call_args_list[1:4]:
        assert call.args[0].url.params["$where"] == (
            "created_date >= '2024-02-29T00:00:00' AND created_date < '2024-03-01T00:00:00'"
        )
    path = Path(event.metadata["parquet_path"].value)
    assert pq.read_table(path)["_source_window_start"][0].as_py().isoformat() == key
    assert not target.exists()


def test_before_calendar_start(api: Mock, target: Path) -> None:
    project = defs()
    with pytest.raises(dg.DagsterUnknownPartitionError):
        dg.materialize(
            list(project.assets), resources=project.resources, selection=[KEY],
            partition_key="2019-12-31",
        )
    api.assert_not_called()
    assert not target.parent.exists()


def test_profile_remains_independent(api: Mock, target: Path, published: dict) -> None:
    api.side_effect = [httpx.Response(200, json=item) for item in (published, PAGES[0][:1])]
    project = defs()
    profile = "nyc311_source_profile"
    result = dg.materialize(list(project.assets), resources=project.resources, selection=[profile])
    assert result.success and api.call_count == 2
    assert result.asset_materializations_for_node(profile)[0].partition is None
    assert not target.parent.exists()


def test_reject_manual_date(api: Mock, target: Path) -> None:
    project = defs()
    with pytest.raises(dg.DagsterInvalidConfigError, match="source_date"):
        dg.materialize(
            list(project.assets), resources=project.resources, selection=[KEY],
            partition_key="2024-02-29",
            run_config={"ops": {KEY: {"config": {"source_date": "2026-12-11"}}}},
        )
    api.assert_not_called()
    assert not target.parent.exists()


@pytest.mark.parametrize("tags", [
    {},
    {"dagster/asset_partition_range_start": "2024-02-28",
     "dagster/asset_partition_range_end": "2024-02-29"},
])
def test_requires_one_day(api: Mock, target: Path, tags: dict[str, str]) -> None:
    project = defs()
    result = dg.materialize(
        list(project.assets), resources=project.resources, selection=[KEY],
        tags=tags, raise_on_error=False,
    )
    assert not result.success
    assert "daily Bronze partition" in str(result.failure_data_for_node(KEY).error)
    api.assert_not_called()
    assert not target.parent.exists()


def test_failed_profile_blocks_bronze(api: Mock, target: Path) -> None:
    api.return_value = httpx.Response(403)
    result = run_graph(fail=True)
    assert not result.success and not result.asset_materializations_for_node(KEY)
    api.assert_called_once()
    assert not target.parent.exists()
