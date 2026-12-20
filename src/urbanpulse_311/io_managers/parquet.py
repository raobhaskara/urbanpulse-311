"""Local, single-day publication for the NYC 311 Bronze contract."""

import os
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager, nullcontext
from datetime import date, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile

import dagster as dg
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ..contracts.bronze import SCHEMA, VERSION
from ..contracts.nyc311 import DATASET_ID, ContractError
from ..extraction.nyc311 import Extraction


def _validate(table: pa.Table, day: date) -> None:
    if not table.num_rows or not table.schema.equals(SCHEMA):
        raise ContractError("Expected nonempty Bronze table with matching schema")
    for field in SCHEMA:
        if not field.nullable and table[field.name].null_count:
            raise ContractError(f"Null in required field {field.name}")
    expected = {
        "_source_dataset_id": DATASET_ID,
        "_contract_version": VERSION,
        "_source_window_start": day,
        "_source_window_end": day + timedelta(days=1),
    }
    for name, value in expected.items():
        if not pc.all(pc.equal(table[name], value)).as_py():
            raise ContractError(f"Invalid Bronze lineage for {name}")
    if not pc.all(pc.starts_with(table["created_date"], day.isoformat() + "T")).as_py():
        raise ContractError("Record outside publication day")
    for name in ("_dagster_run_id", "_ingested_at_utc"):
        if pc.count_distinct(table[name]).as_py() != 1:
            raise ContractError(f"Inconsistent {name}")


def _input_day(context: dg.InputContext) -> date:
    sources = [context.definition_metadata]
    if context.upstream_output is not None:
        sources.append(context.upstream_output.definition_metadata)
    if isinstance(context.config, dict):
        sources.append(context.config)
    dates = []
    for source in sources:
        if "source_date" in source:
            raw = source["source_date"]
            if isinstance(raw, dg.MetadataValue):
                raw = raw.value
            if not isinstance(raw, str) or date.fromisoformat(raw).isoformat() != raw:
                raise ValueError("Expected source_date in YYYY-MM-DD format")
            dates.append(date.fromisoformat(raw))
    if len(set(dates)) != 1:
        raise ValueError("Provide one unambiguous source_date")
    return dates[0]


class BronzeParquetIOManager(dg.ConfigurableIOManager):
    """Store one validated Snappy Parquet file per source day."""

    data_root: str | None = None
    _active: tuple[Path, str] | None = None
    _cleanup: ExitStack | None = None

    def reserve_for_run(self, day: date, run_id: str) -> None:
        """Keep the lock through output handling, including a failed write."""
        if self._cleanup is not None:
            raise RuntimeError("A Bronze window is already reserved")
        self._cleanup = ExitStack()
        self._cleanup.enter_context(self.reserve(day, run_id))

    def teardown_after_execution(self, context: dg.InitResourceContext) -> None:
        if self._cleanup is not None:
            self._cleanup.close()
            self._cleanup = None

    def path_for(self, day: date) -> Path:
        setting = self.data_root or os.getenv("URBANPULSE_DATA_ROOT")
        root = Path(setting).expanduser() if setting else Path.home() / "urbanpulse_runtime" / "data"
        if not root.is_absolute():
            raise ValueError("Expected absolute data root")
        root = root.resolve()
        target = (root / "bronze" / "nyc311_requests" / day.strftime("%Y/%m")
                  / f"nyc311_{day.isoformat()}.parquet")
        if target.resolve() != target or any(
            part.lower().startswith("onedrive") for part in root.parts
        ):
            raise ValueError("Avoid redirected paths and OneDrive")
        for parent in target.parents:
            if (parent / ".git").exists():
                raise ValueError("Keep runtime storage outside Git")
        for name in ("OneDrive", "OneDriveCommercial", "OneDriveConsumer"):
            folder = os.getenv(name)
            if folder and target.is_relative_to(Path(folder).resolve()):
                raise ValueError("Keep runtime storage outside OneDrive")
        return target

    @contextmanager
    def reserve(self, day: date, run_id: str) -> Iterator[None]:
        """Hold across extraction and output handling in the same execution context."""
        path = self.path_for(day)
        path.parent.mkdir(parents=True, exist_ok=True)
        lock = path.with_suffix(".lock")
        try:
            stream = lock.open("x", encoding="utf-8")
        except FileExistsError:
            raise RuntimeError(f"Bronze day {day} already locked") from None
        try:
            with stream:
                stream.write(run_id)
            previous = self._active
            self._active = (path, run_id)
            try:
                yield
            finally:
                self._active = previous
        finally:
            lock.unlink(missing_ok=True)

    def handle_output(self, context: dg.OutputContext, obj: Extraction) -> None:
        lineage = obj.lineage
        day = lineage.start
        path = self.path_for(day)
        if lineage.run_id != context.run_id or lineage.end != day + timedelta(days=1):
            raise ContractError("Output run or source window mismatch")
        if obj.expected_rows != obj.table.num_rows:
            raise ContractError("Incomplete extraction")
        _validate(obj.table, day)
        if (obj.table["_dagster_run_id"][0].as_py() != lineage.run_id
                or obj.table["_ingested_at_utc"][0].as_py() != lineage.ingested_at):
            raise ContractError("Output lineage mismatch")

        reservation = self._active
        if reservation is not None and reservation[1] == context.run_id and reservation[0] != path:
            raise ContractError("Output does not match reserved day")
        held = reservation == (path, context.run_id)
        with nullcontext() if held else self.reserve(day, context.run_id):
            with NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False) as stream:
                temp = Path(stream.name)
            try:
                pq.write_table(obj.table, temp, compression="snappy")
                with pq.ParquetFile(temp) as reader:
                    if (reader.metadata.num_rows != obj.expected_rows
                            or not reader.read().equals(obj.table)):
                        raise ContractError("Parquet verification failed")
                size = temp.stat().st_size
                os.replace(temp, path)
            finally:
                temp.unlink(missing_ok=True)
            context.add_output_metadata({
                "parquet_path": dg.MetadataValue.path(str(path)),
                "parquet_rows": obj.expected_rows,
                "file_size_bytes": size,
                "parquet_compression": "snappy",
            })

    def load_input(self, context: dg.InputContext) -> pa.Table:
        day = _input_day(context)
        path = self.path_for(day)
        with pq.ParquetFile(path) as reader:
            table = reader.read()
        _validate(table, day)
        return table
