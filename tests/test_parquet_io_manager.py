import json
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import Mock

import dagster as dg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from urbanpulse_311.contracts.bronze import Lineage, build_page, inspect_schema
from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.definitions import defs
from urbanpulse_311.extraction.nyc311 import Extraction
from urbanpulse_311.io_managers import parquet
from urbanpulse_311.io_managers.parquet import BronzeParquetIOManager
from urbanpulse_311.partitions import nyc311_daily_partitions

KEY = "nyc311_bronze_requests"
DAY = date(2024, 12, 11)
PAGES = json.loads(
    (Path(__file__).parent / "fixtures/bronze_pages.json").read_text().replace("2026-12", "2024-12")
)


def output_for(run_id: str, day: date = DAY) -> dg.OutputContext:
    return dg.build_output_context(
        run_id=run_id, asset_key=KEY, partition_key=day.isoformat(),
        asset_partitions_def=nyc311_daily_partitions,
    )


def result(run: str = "run1") -> Extraction:
    lineage = Lineage(DAY, date(2024, 12, 12), datetime(2024, 12, 13, tzinfo=UTC), run)
    batches = [build_page(rows, lineage).batch for rows in PAGES]
    return Extraction(
        table=pa.Table.from_batches(batches), lineage=lineage, schema_report=inspect_schema([]),
        publication=1, expected_rows=3, pages=2, duration_seconds=1.0, attempts=6,
        retries=0, retry_wait_seconds=0, closed_before_created=1, invalid_closed_date=1,
    )


@pytest.fixture
def manager(tmp_path: Path) -> BronzeParquetIOManager:
    return BronzeParquetIOManager(data_root=str(tmp_path))


def test_round_trip(manager: BronzeParquetIOManager, tmp_path: Path) -> None:
    obj = result()
    with output_for("run1") as output:
        manager.handle_output(output, obj)
        metadata = output.get_logged_metadata()
    path = tmp_path / "bronze/nyc311_requests/2024/12/nyc311_2024-12-11.parquet"
    assert manager.path_for(DAY) == path
    assert metadata["file_size_bytes"].value == path.stat().st_size > 0
    assert metadata["parquet_rows"].value == 3
    assert metadata["parquet_path"].value == str(path)
    assert pq.read_metadata(path).row_group(0).column(0).compression == "SNAPPY"
    with dg.build_input_context(
        asset_key=KEY, partition_key=DAY.isoformat(), asset_partitions_def=nyc311_daily_partitions,
    ) as ctx:
        assert manager.load_input(ctx).equals(obj.table)


def test_rerun_and_exclusive_lock(manager: BronzeParquetIOManager) -> None:
    path = manager.path_for(DAY)
    with manager.reserve(DAY, "run1"):
        with output_for("run2") as ctx:
            with pytest.raises(RuntimeError, match="locked"):
                manager.handle_output(ctx, result("run2"))
        with output_for("run1") as ctx:
            manager.handle_output(ctx, result())
    before = path.read_bytes()
    with output_for("run2") as ctx:
        manager.handle_output(ctx, result("run2"))
    assert path.read_bytes() != before
    assert pq.read_table(path).equals(result("run2").table)
    assert list(path.parent.iterdir()) == [path]


@pytest.mark.parametrize("failure", ["write", "readback", "replace"])
def test_failure_preserves_previous(
    manager: BronzeParquetIOManager, monkeypatch: pytest.MonkeyPatch, failure: str,
) -> None:
    path = manager.path_for(DAY)
    with output_for("run1") as ctx:
        manager.handle_output(ctx, result())
    previous = path.read_bytes()
    other = path.parent / "other.tmp"
    other.write_bytes(b"unrelated")
    with output_for("run2") as ctx:
        if failure == "write":
            monkeypatch.setattr(pq, "write_table", Mock(side_effect=OSError("write")))
        elif failure == "readback":
            write = pq.write_table
            monkeypatch.setattr(pq, "write_table", lambda table, path, **kw: write(result().table, path))
        else:
            monkeypatch.setattr(parquet.os, "replace", Mock(side_effect=PermissionError("busy")))
        with pytest.raises((OSError, ContractError)):
            manager.handle_output(ctx, result("run2"))
    assert path.read_bytes() == previous
    assert set(path.parent.iterdir()) == {path, other}


def test_reject_invalid_output(manager: BronzeParquetIOManager) -> None:
    obj = result()
    with output_for("run1") as ctx:
        for bad in (replace(obj, expected_rows=4), result("other"),
                    replace(obj, table=obj.table.drop(["status"])),
                    replace(obj, table=result("other").table)):
            with pytest.raises(ContractError):
                manager.handle_output(ctx, bad)
    assert not manager.path_for(DAY).exists()


def test_read_errors(manager: BronzeParquetIOManager) -> None:
    with dg.build_input_context() as ctx:
        with pytest.raises(ContractError, match="exactly one"):
            manager.load_input(ctx)
    path = manager.path_for(DAY)
    with dg.build_input_context(asset_key=KEY, partition_key=DAY.isoformat()) as ctx:
        with pytest.raises(FileNotFoundError):
            manager.load_input(ctx)
        path.parent.mkdir(parents=True)
        pq.write_table(pa.table({"wrong": [1]}), path)
        with pytest.raises(ContractError):
            manager.load_input(ctx)


def test_empty_cannot_replace_prior_data(manager: BronzeParquetIOManager) -> None:
    obj = result()
    path = manager.path_for(DAY)
    empty = replace(obj, table=obj.table.slice(0, 0), expected_rows=0, pages=0)
    with output_for("run1") as ctx:
        with pytest.raises(ContractError, match="approval"):
            manager.handle_output(ctx, empty)
        assert not path.exists()
        manager.handle_output(ctx, obj)
    before = path.read_bytes()
    with output_for("run1") as ctx:
        with pytest.raises(ContractError, match="nonempty"):
            manager.handle_output(ctx, replace(empty, empty_approved_for=DAY))
    assert path.read_bytes() == before and not path.with_suffix(".lock").exists()


def test_legacy_and_damaged_observations(manager: BronzeParquetIOManager) -> None:
    obj = result()
    path = manager.path_for(DAY)
    path.parent.mkdir(parents=True)
    pq.write_table(obj.table, path)
    with dg.build_input_context(asset_key=KEY, partition_key=DAY.isoformat()) as ctx:
        assert manager.load_input(ctx).equals(obj.table)
        with output_for("run1") as output:
            manager.handle_output(output, obj)
        table = pq.read_table(path)
        changed = table.set_column(
            table.schema.get_field_index("status"), table.schema.field("status"),
            pa.array(["changed"] * table.num_rows),
        )
        pq.write_table(changed, path)
        with pytest.raises(ContractError, match="digest"):
            manager.load_input(ctx)


def test_missing_temp_metadata_blocks_publication(
    manager: BronzeParquetIOManager, monkeypatch: pytest.MonkeyPatch,
) -> None:
    write = pq.write_table
    monkeypatch.setattr(pq, "write_table",
                        lambda table, path, **kw: write(table.replace_schema_metadata(None), path))
    with output_for("run1") as ctx:
        with pytest.raises(ContractError, match="Missing"):
            manager.handle_output(ctx, result())
    assert not list(manager.path_for(DAY).parent.iterdir())


def test_stale_lock_and_aborted_extraction(manager: BronzeParquetIOManager) -> None:
    path = manager.path_for(DAY)
    lock = path.with_suffix(".lock")
    with pytest.raises(RuntimeError, match="aborted"):
        with manager.reserve(DAY, "run1"):
            assert lock.read_text() == "run1"
            raise RuntimeError("aborted")
    assert not lock.exists()
    lock.write_text("prior-owner")
    with output_for("run1") as ctx:
        with pytest.raises(RuntimeError, match="locked"):
            manager.handle_output(ctx, result())
    assert lock.read_text() == "prior-owner"
    assert not path.exists()


def test_metadata_failure_after_replace(manager: BronzeParquetIOManager) -> None:
    output = Mock(
        spec=dg.OutputContext, run_id="run1", has_asset_partitions=True,
        asset_partition_keys=[DAY.isoformat()], asset_partition_key=DAY.isoformat(),
    )
    output.add_output_metadata.side_effect = RuntimeError("event failed")
    with pytest.raises(RuntimeError, match="event failed"):
        manager.handle_output(output, result())
    path = manager.path_for(DAY)
    assert pq.read_table(path).equals(result().table)
    assert list(path.parent.iterdir()) == [path]


def test_downstream_loads_mapped_day(manager: BronzeParquetIOManager) -> None:
    obj = result()
    with output_for("run1") as ctx:
        manager.handle_output(ctx, obj)

    @dg.asset(
        partitions_def=nyc311_daily_partitions,
        ins={"requests": dg.AssetIn(
            key=dg.AssetKey(KEY),
            partition_mapping=dg.TimeWindowPartitionMapping(start_offset=-1, end_offset=-1),
        )},
    )
    def read_yesterday(requests: pa.Table) -> int:
        assert requests.equals(obj.table)
        return requests.num_rows

    project = defs()
    run = dg.materialize(
        [*project.assets, read_yesterday],
        resources={**project.resources, "bronze_parquet": manager},
        selection=["read_yesterday"], partition_key="2024-12-12",
    )
    assert run.success and run.output_for_node("read_yesterday") == 3
    assert not run.asset_materializations_for_node(KEY)


def test_mismatched_partition_preserves_file(manager: BronzeParquetIOManager) -> None:
    with output_for("run1") as ctx:
        manager.handle_output(ctx, result())
    path = manager.path_for(DAY)
    before = path.read_bytes()
    other = date(2024, 12, 12)
    with output_for("run2", other) as ctx:
        with pytest.raises(ContractError, match="window"):
            manager.handle_output(ctx, result("run2"))
    assert not manager.path_for(other).exists()
    assert path.read_bytes() == before
    assert list(path.parent.iterdir()) == [path]


def test_wrong_day_in_stored_file(manager: BronzeParquetIOManager) -> None:
    other = date(2024, 12, 12)
    path = manager.path_for(other)
    path.parent.mkdir(parents=True)
    pq.write_table(result().table, path)
    with dg.build_input_context(asset_key=KEY, partition_key=other.isoformat()) as ctx:
        with pytest.raises(ContractError, match="_source_window_start"):
            manager.load_input(ctx)


def test_wrong_creation_day_blocks_write(manager: BronzeParquetIOManager) -> None:
    obj = result()
    wrong = obj.table.set_column(
        obj.table.schema.get_field_index("created_date"), obj.table.schema.field("created_date"),
        pa.array(["2024-12-12T00:00:00"] * obj.table.num_rows),
    )
    with output_for("run1") as ctx:
        with pytest.raises(ContractError, match="outside publication day"):
            manager.handle_output(ctx, replace(obj, table=wrong))
    assert not manager.path_for(DAY).exists()


def test_no_manual_date_fallback(manager: BronzeParquetIOManager) -> None:
    with dg.build_input_context(config={"source_date": DAY.isoformat()}) as ctx:
        with pytest.raises(ContractError, match="exactly one"):
            manager.load_input(ctx)
    with dg.build_output_context(run_id="run1") as ctx:
        with pytest.raises(ContractError, match="exactly one"):
            manager.handle_output(ctx, result())
    assert not manager.path_for(DAY).exists()


def test_multiple_asset_dates_fail(manager: BronzeParquetIOManager) -> None:
    selection = dg.PartitionKeyRange("2024-12-11", "2024-12-12")
    with dg.build_input_context(
        asset_key=KEY, asset_partition_key_range=selection,
        asset_partitions_def=nyc311_daily_partitions,
    ) as ctx:
        with pytest.raises(ContractError, match="exactly one"):
            manager.load_input(ctx)
    with dg.build_output_context(
        asset_key=KEY, asset_partition_key_range=selection,
        asset_partitions_def=nyc311_daily_partitions, run_id="run1",
    ) as ctx:
        with pytest.raises(ContractError, match="exactly one"):
            manager.handle_output(ctx, result())
    assert not manager.path_for(DAY).exists()


@pytest.mark.parametrize("key", ["2019-12-31", "2099-01-01", "invalid"])
def test_invalid_partition_key(manager: BronzeParquetIOManager, key: str) -> None:
    with dg.build_input_context(asset_key=KEY, partition_key=key) as ctx:
        with pytest.raises(ContractError):
            manager.load_input(ctx)


def test_external_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    assert BronzeParquetIOManager().path_for(DAY).is_relative_to(tmp_path)
    repo = tmp_path / "repo"
    (repo / ".git").mkdir(parents=True)
    for root in ("relative", str(tmp_path / "OneDrive"), str(repo / "data")):
        with pytest.raises(ValueError):
            BronzeParquetIOManager(data_root=root).path_for(DAY)
