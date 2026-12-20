"""Run the registered graph in process using synthetic HTTP and local storage."""

import json
import time
from pathlib import Path
from unittest.mock import Mock

import dagster as dg
import httpx
import pyarrow.parquet as pq
import pytest

from urbanpulse_311.definitions import defs
from urbanpulse_311.io_managers import parquet

KEY = "nyc311_bronze_requests"
PAGES = json.loads((Path(__file__).parent / "fixtures/bronze_pages.json").read_text())


@pytest.fixture
def target(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    return tmp_path / "bronze/nyc311_requests/2026/12/nyc311_2026-12-11.parquet"


def run_graph(*, only_bronze: bool = False, fail: bool = False) -> dg.ExecuteInProcessResult:
    project = defs()
    return dg.materialize(
        list(project.assets), resources=project.resources,
        selection=[KEY] if only_bronze else None,
        run_config={"ops": {KEY: {"config": {"page_size": 2}}}},
        raise_on_error=not fail,
    )


@pytest.mark.parametrize("failure", [None, "publication", "extraction"])
def test_registered_graph(
    api: Mock, target: Path, metadata_payload: dict, monkeypatch: pytest.MonkeyPatch,
    failure: str | None,
) -> None:
    baseline = Path(__file__).parents[1] / "src/urbanpulse_311/contracts/nyc311_schema.json"
    fields = json.loads(baseline.read_text())["fields"]
    metadata_payload["rowIdentifierColumnId"] = 101
    metadata_payload["columns"] = [
        {"fieldName": name, "dataTypeName": kind, "id": 101 if name == "unique_key" else i}
        for i, (name, kind) in enumerate(fields.items(), 102)
    ]
    metadata_payload["rowsUpdatedAt"] = int(time.time())
    count = [{"n": "0" if failure == "extraction" else "3"}]
    responses = iter([
        metadata_payload, PAGES[0][:1], metadata_payload, count,
        httpx.Response(429), *PAGES, count, metadata_payload,
    ])
    lock = target.with_suffix(".lock")
    owners = []

    def respond(request: httpx.Request) -> httpx.Response:
        if api.call_count > 2:
            owners.append(lock.read_text())
        response = next(responses)
        return response if isinstance(response, httpx.Response) else httpx.Response(200, json=response)

    original = parquet.os.replace

    def publish(src: Path, dest: Path) -> None:
        if Path(dest) == target:
            owners.append(lock.read_text())
            if failure == "publication":
                raise PermissionError("simulated sharing violation")
        original(src, dest)

    monkeypatch.setattr(parquet.os, "replace", publish)
    api.side_effect = respond
    result = run_graph(fail=failure is not None)
    if failure:
        assert not result.success and not result.asset_materializations_for_node(KEY)
        assert len(owners) == (2 if failure == "extraction" else 8)
        assert not list(target.parent.iterdir())
        return
    assert result.success and owners == [result.run_id] * 8
    assert not lock.exists()
    table = pq.read_table(target)
    assert table.num_rows == 3 and table["_dagster_run_id"].to_pylist() == [result.run_id] * 3
    metadata = result.asset_materializations_for_node(KEY)[0].metadata
    assert metadata["file_size_bytes"].value == target.stat().st_size
    assert metadata["dagster/row_count"].value == metadata["parquet_rows"].value == 3
    assert metadata["page_count"].value == 2
    assert metadata["schema_drift"].value["added"] == []
    assert metadata["http_attempts"].value == 7
    assert metadata["http_retries"].value == 1
    assert metadata["source_window_end_exclusive"].value == "2026-12-12"


def test_bronze_alone_is_blocked(api: Mock, target: Path) -> None:
    result = run_graph(only_bronze=True, fail=True)
    assert not result.success and "same run" in str(result.failure_data_for_node(KEY).error)
    api.assert_not_called()
    assert not target.parent.exists()


def test_failed_profile_blocks_bronze(api: Mock, target: Path) -> None:
    api.return_value = httpx.Response(403)
    result = run_graph(fail=True)
    assert not result.success and not result.asset_materializations_for_node(KEY)
    api.assert_called_once()
    assert not target.parent.exists()
