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
from urbanpulse_311.extraction.nyc311 import Extraction
from urbanpulse_311.io_managers import parquet
from urbanpulse_311.io_managers.parquet import BronzeParquetIOManager

DAY = date(2026, 12, 11)
PAGES = json.loads((Path(__file__).parent / "fixtures/bronze_pages.json").read_text())


def result(run: str = "run1") -> Extraction:
    lineage = Lineage(DAY, date(2026, 12, 12), datetime(2026, 12, 13, tzinfo=UTC), run)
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
    with dg.build_output_context(run_id="run1") as output:
        manager.handle_output(output, obj)
        metadata = output.get_logged_metadata()
    path = tmp_path / "bronze/nyc311_requests/2026/12/nyc311_2026-12-11.parquet"
    assert manager.path_for(DAY) == path
    assert metadata["file_size_bytes"].value == path.stat().st_size > 0
    assert metadata["parquet_rows"].value == 3
    assert metadata["parquet_path"].value == str(path)
    assert pq.read_metadata(path).row_group(0).column(0).compression == "SNAPPY"
    with dg.build_input_context(config={"source_date": DAY.isoformat()}) as ctx:
        assert manager.load_input(ctx).equals(obj.table)
    with dg.build_output_context(definition_metadata={"source_date": DAY.isoformat()}) as upstream:
        with dg.build_input_context(upstream_output=upstream) as ctx:
            assert manager.load_input(ctx).equals(obj.table)
        with dg.build_input_context(upstream_output=upstream, config={"source_date": "2026-12-10"}) as ctx:
            with pytest.raises(ValueError, match="unambiguous"):
                manager.load_input(ctx)


def test_rerun_and_exclusive_lock(manager: BronzeParquetIOManager) -> None:
    path = manager.path_for(DAY)
    with manager.reserve(DAY, "run1"):
        with dg.build_output_context(run_id="run2") as ctx:
            with pytest.raises(RuntimeError, match="locked"):
                manager.handle_output(ctx, result("run2"))
        with dg.build_output_context(run_id="run1") as ctx:
            manager.handle_output(ctx, result())
    before = path.read_bytes()
    with dg.build_output_context(run_id="run2") as ctx:
        manager.handle_output(ctx, result("run2"))
    assert path.read_bytes() != before
    assert pq.read_table(path).equals(result("run2").table)
    assert list(path.parent.iterdir()) == [path]


@pytest.mark.parametrize("failure", ["write", "readback", "replace"])
def test_failure_preserves_previous(
    manager: BronzeParquetIOManager, monkeypatch: pytest.MonkeyPatch, failure: str,
) -> None:
    path = manager.path_for(DAY)
    with dg.build_output_context(run_id="run1") as ctx:
        manager.handle_output(ctx, result())
    previous = path.read_bytes()
    other = path.parent / "other.tmp"
    other.write_bytes(b"unrelated")
    with dg.build_output_context(run_id="run2") as ctx:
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
    with dg.build_output_context(run_id="run1") as ctx:
        for bad in (replace(obj, expected_rows=4), result("other"),
                    replace(obj, table=obj.table.drop(["status"])),
                    replace(obj, table=result("other").table)):
            with pytest.raises(ContractError):
                manager.handle_output(ctx, bad)
    assert not manager.path_for(DAY).exists()


def test_read_errors(manager: BronzeParquetIOManager) -> None:
    with dg.build_input_context() as ctx:
        with pytest.raises(ValueError, match="unambiguous"):
            manager.load_input(ctx)
    path = manager.path_for(DAY)
    with dg.build_input_context(definition_metadata={"source_date": DAY.isoformat()}) as ctx:
        with pytest.raises(FileNotFoundError):
            manager.load_input(ctx)
        path.parent.mkdir(parents=True)
        pq.write_table(pa.table({"wrong": [1]}), path)
        with pytest.raises(ContractError):
            manager.load_input(ctx)


def test_stale_lock_and_aborted_extraction(manager: BronzeParquetIOManager) -> None:
    path = manager.path_for(DAY)
    lock = path.with_suffix(".lock")
    with pytest.raises(RuntimeError, match="aborted"):
        with manager.reserve(DAY, "run1"):
            assert lock.read_text() == "run1"
            raise RuntimeError("aborted")
    assert not lock.exists()
    lock.write_text("prior-owner")
    with dg.build_output_context(run_id="run1") as ctx:
        with pytest.raises(RuntimeError, match="locked"):
            manager.handle_output(ctx, result())
    assert lock.read_text() == "prior-owner"
    assert not path.exists()


def test_metadata_failure_after_replace(manager: BronzeParquetIOManager) -> None:
    output = Mock(spec=dg.OutputContext, run_id="run1")
    output.add_output_metadata.side_effect = RuntimeError("event failed")
    with pytest.raises(RuntimeError, match="event failed"):
        manager.handle_output(output, result())
    path = manager.path_for(DAY)
    assert pq.read_table(path).equals(result().table)
    assert list(path.parent.iterdir()) == [path]


def test_external_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    assert BronzeParquetIOManager().path_for(DAY).is_relative_to(tmp_path)
    repo = tmp_path / "repo"
    (repo / ".git").mkdir(parents=True)
    for root in ("relative", str(tmp_path / "OneDrive"), str(repo / "data")):
        with pytest.raises(ValueError):
            BronzeParquetIOManager(data_root=root).path_for(DAY)
