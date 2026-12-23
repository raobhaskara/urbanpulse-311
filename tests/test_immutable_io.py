"""Opt-in Dagster integration with mocked NYC calls and isolated data roots."""

from datetime import date
from hashlib import sha256
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import dagster as dg
import httpx
import pyarrow as pa
import pytest

from urbanpulse_311.contracts.manifest import decode_manifest
from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.definitions import defs
from urbanpulse_311.io_managers.parquet import BronzeParquetIOManager
from urbanpulse_311.partitions import nyc311_daily_partitions
from urbanpulse_311.storage import observations

KEY = "nyc311_bronze_requests"
DAY = "2024-12-11"
ROW = {"unique_key": "0001", "created_date": DAY + "T01:00:00",
       ":updated_at": "2024-12-12T01:00:00Z"}


def source(api: Mock, published: dict, *, empty: bool = False) -> None:
    count = [{"n": "0" if empty else "1"}]
    pages = [] if empty else [[ROW]]
    api.side_effect = [httpx.Response(200, json=value)
                       for value in (published, count, *pages, count, published)]


def run(tmp_path: Path, *, operation: str | None = None, empty: bool = False,
        fail: bool = False) -> dg.ExecuteInProcessResult:
    project = defs()
    config = {}
    if operation is not None:
        config["recovery_operation_id"] = operation
    if empty:
        config["empty_approved_for"] = DAY
    return dg.materialize(
        list(project.assets), resources=project.resources, selection=[KEY], partition_key=DAY,
        run_config={
            "resources": {"bronze_parquet": {"config": {
                "data_root": str(tmp_path),
            }}},
            "ops": {KEY: {"config": config}},
        }, raise_on_error=not fail,
    )


def metadata(result: dg.ExecuteInProcessResult) -> dict:
    assert result.success
    event, = result.asset_materializations_for_node(KEY)
    assert event.partition == DAY
    return {name: value.value for name, value in event.metadata.items()}


def test_publish_and_recover(tmp_path: Path, api: Mock, published: dict) -> None:
    source(api, published)
    first = run(tmp_path)
    values = metadata(first)
    assert api.call_count == 5
    assert values["operation_id"] == first.run_id == values["dagster_run_id"]
    assert not values["recovered"] and values["is_current"]
    raw = Path(values["manifest_path"]).read_bytes()
    assert sha256(raw).hexdigest() == values["manifest_sha256"]
    doc = decode_manifest(raw)
    assert doc["observation_id"] == values["observation_id"]
    assert doc["provenance"]["marker_after"] == published["rowsUpdatedAt"]
    assert Path(values["parquet_path"]).is_relative_to(tmp_path)
    assert not list(tmp_path.rglob("nyc311_*.parquet"))
    assert set(BronzeParquetIOManager.model_fields) == {"data_root"}
    api.reset_mock()
    retry = run(tmp_path, operation=first.run_id)
    recovered = metadata(retry)
    api.assert_not_called()
    assert recovered["recovered"] and recovered["http_attempts"] == 0
    assert recovered["dagster_run_id"] == first.run_id
    assert recovered["materialization_run_id"] == retry.run_id != first.run_id
    assert recovered["manifest_sha256"] == values["manifest_sha256"]
    assert len(list(tmp_path.rglob("manifest.json"))) == 1
    assert not list(tmp_path.rglob("*.lock"))


@pytest.mark.parametrize("pin", [False, True])
def test_mapped_read(tmp_path: Path, api: Mock, published: dict, pin: bool) -> None:
    source(api, published)
    first = metadata(run(tmp_path))
    source(api, published)
    second = metadata(run(tmp_path))
    assert first["observation_id"] != second["observation_id"]
    api.reset_mock()
    expected = first if pin else second

    @dg.asset(
        partitions_def=nyc311_daily_partitions,
        ins={"requests": dg.AssetIn(
            key=dg.AssetKey(KEY),
            metadata={"observation_id": first["observation_id"]} if pin else {},
            partition_mapping=dg.TimeWindowPartitionMapping(start_offset=-1, end_offset=-1),
        )},
    )
    def yesterday(requests: pa.Table) -> str:
        return requests["_dagster_run_id"][0].as_py()

    project = defs()
    result = dg.materialize(
        [*project.assets, yesterday], resources=project.resources, selection=["yesterday"],
        partition_key="2024-12-12", run_config={"resources": {"bronze_parquet": {
            "config": {"data_root": str(tmp_path)},
        }}},
    )
    assert result.output_for_node("yesterday") == expected["dagster_run_id"]
    stale = run(tmp_path, operation=first["operation_id"], fail=True)
    assert not stale.success and not stale.asset_materializations_for_node(KEY)
    api.assert_not_called()


def test_unknown_recovery_cannot_extract(
    tmp_path: Path, api: Mock,
) -> None:
    failed = run(tmp_path, operation=str(uuid4()), fail=True)
    assert not failed.success and not failed.asset_materializations_for_node(KEY)
    assert not list(tmp_path.rglob("intent.json"))
    assert not list(tmp_path.rglob("*.lock"))
    api.assert_not_called()


@pytest.mark.parametrize("failure", ["pointer", "event"])
def test_resume_failed_output(
    tmp_path: Path, api: Mock, published: dict, monkeypatch: pytest.MonkeyPatch, failure: str,
) -> None:
    source(api, published)
    replace = observations.os.replace
    log_metadata = dg.OutputContext.add_output_metadata

    def interrupt_pointer(src, dest):
        if Path(dest).parent.name == "current":
            raise OSError("simulated pointer failure")
        return replace(src, dest)

    def interrupt_event(context, values):
        if "manifest_sha256" in values:
            raise RuntimeError("simulated event failure")
        return log_metadata(context, values)

    with monkeypatch.context() as patch:
        if failure == "pointer":
            patch.setattr(observations.os, "replace", interrupt_pointer)
        else:
            patch.setattr(dg.OutputContext, "add_output_metadata", interrupt_event)
        failed = run(tmp_path, fail=True)
    assert not failed.success and not failed.asset_materializations_for_node(KEY)
    assert not list(tmp_path.rglob("*.lock"))
    assert bool(list(tmp_path.rglob(f"{DAY}.json"))) == (failure == "event")
    manifest, = tmp_path.rglob("manifest.json")
    raw = manifest.read_bytes()
    api.reset_mock()
    values = metadata(run(tmp_path, operation=failed.run_id))
    assert values["recovered"] and values["dagster_run_id"] == failed.run_id
    assert values["manifest_sha256"] == sha256(raw).hexdigest()
    api.assert_not_called()


def test_unsealed_failure_requires_fresh_run(
    tmp_path: Path, api: Mock, published: dict,
) -> None:
    source(api, published, empty=True)
    failed = run(tmp_path, fail=True)
    assert not failed.success and not list(tmp_path.rglob("*.lock"))
    api.reset_mock()
    assert not run(tmp_path, operation=failed.run_id, fail=True).success
    api.assert_not_called()
    source(api, published, empty=True)
    empty = metadata(run(tmp_path, empty=True))
    assert empty["is_empty"] and empty["parquet_rows"] == 0
    source(api, published)
    nonempty = metadata(run(tmp_path))
    source(api, published, empty=True)
    assert not run(tmp_path, empty=True, fail=True).success
    current = observations.ObservationStore(tmp_path).read(date.fromisoformat(DAY))
    assert current.manifest_sha256 == nonempty["manifest_sha256"]
    assert not list(tmp_path.rglob("*.lock"))
