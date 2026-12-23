import json
from dataclasses import replace
from datetime import UTC, date, datetime
from pathlib import Path

import dagster as dg
import pyarrow as pa
import pytest

from urbanpulse_311.contracts.bronze import Lineage, build_page, inspect_schema
from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.extraction.nyc311 import Extraction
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


def test_reject_invalid_output(manager: BronzeParquetIOManager) -> None:
    obj = result()
    with output_for("run1") as ctx:
        for bad in (replace(obj, expected_rows=4), result("other"),
                    replace(obj, table=obj.table.drop(["status"])),
                    replace(obj, table=result("other").table)):
            with pytest.raises(ContractError):
                manager.handle_output(ctx, bad)
    assert not list(manager.observation_store().current_daily())


def test_wrong_creation_day_blocks_write(manager: BronzeParquetIOManager) -> None:
    obj = result()
    wrong = obj.table.set_column(
        obj.table.schema.get_field_index("created_date"), obj.table.schema.field("created_date"),
        pa.array(["2024-12-12T00:00:00"] * obj.table.num_rows),
    )
    with output_for("run1") as ctx:
        with pytest.raises(ContractError, match="outside publication day"):
            manager.handle_output(ctx, replace(obj, table=wrong))
    assert not list(manager.observation_store().current_daily())


def test_no_manual_date_fallback(manager: BronzeParquetIOManager) -> None:
    with dg.build_input_context(config={"source_date": DAY.isoformat()}) as ctx:
        with pytest.raises(ContractError, match="exactly one"):
            manager.load_input(ctx)
    with dg.build_output_context(run_id="run1") as ctx:
        with pytest.raises(ContractError, match="exactly one"):
            manager.handle_output(ctx, result())
    assert not list(manager.observation_store().current_daily())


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
    assert not list(manager.observation_store().current_daily())


@pytest.mark.parametrize("key", ["2019-12-31", "2099-01-01", "invalid"])
def test_invalid_partition_key(manager: BronzeParquetIOManager, key: str) -> None:
    with dg.build_input_context(asset_key=KEY, partition_key=key) as ctx:
        with pytest.raises(ContractError):
            manager.load_input(ctx)


def test_external_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    assert BronzeParquetIOManager().observation_store().root.is_relative_to(tmp_path)
    repo = tmp_path / "repo"
    (repo / ".git").mkdir(parents=True)
    for root in ("relative", str(tmp_path / "OneDrive"), str(repo / "data")):
        with pytest.raises((ValueError, ContractError)):
            BronzeParquetIOManager(data_root=root).observation_store().root
