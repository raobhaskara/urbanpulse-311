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
from ..contracts.observation import (
    OBSERVATION_KEY, encode_observation, observation, verify_observation,
)
from ..extraction.nyc311 import Extraction
from ..partitions import nyc311_daily_partitions


def _validate(table: pa.Table, day: date) -> None:
    if not table.schema.equals(SCHEMA):
        raise ContractError("Expected Bronze table with matching schema")
    if not table.num_rows:
        return  # Empty files carry their lineage in the required observation metadata.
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


def _partition_day(context: dg.InputContext | dg.OutputContext) -> date:
    """Use the asset's mapped partition, which can differ from the run key."""
    if not context.has_asset_partitions or len(context.asset_partition_keys) != 1:
        raise ContractError("Expected exactly one Bronze asset partition")
    key = context.asset_partition_key
    if not nyc311_daily_partitions.has_partition_key(key):
        raise ContractError("Expected a completed NYC 311 daily partition")
    day = date.fromisoformat(key)
    if day.isoformat() != key:
        raise ContractError("Expected a YYYY-MM-DD partition key")
    return day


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
        day = _partition_day(context)
        if lineage.start != day or lineage.end != day + timedelta(days=1):
            raise ContractError("Source window does not match output partition")
        if lineage.run_id != context.run_id:
            raise ContractError("Output run mismatch")
        path = self.path_for(day)
        if obj.expected_rows != obj.table.num_rows:
            raise ContractError("Incomplete extraction")
        _validate(obj.table, day)
        if not obj.table.num_rows and (obj.empty_approved_for != day or obj.pages != 0):
            raise ContractError("Empty output requires matching approval and zero pages")
        if obj.table.num_rows and (
            obj.table["_dagster_run_id"][0].as_py() != lineage.run_id
            or obj.table["_ingested_at_utc"][0].as_py() != lineage.ingested_at
        ):
            raise ContractError("Output lineage mismatch")

        reservation = self._active
        if reservation is not None and reservation[1] == context.run_id and reservation[0] != path:
            raise ContractError("Output does not match reserved day")
        held = reservation == (path, context.run_id)
        with nullcontext() if held else self.reserve(day, context.run_id):
            if not obj.table.num_rows and path.exists() and pq.read_metadata(path).num_rows:
                raise ContractError("Cannot replace a nonempty Bronze partition with zero rows")
            values = observation(obj.table, lineage, obj.publication)
            table = obj.table.replace_schema_metadata({
                **(obj.table.schema.metadata or {}),
                OBSERVATION_KEY: encode_observation(values),
            })
            with NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False) as stream:
                temp = Path(stream.name)
            try:
                pq.write_table(table, temp, compression="snappy")
                with pq.ParquetFile(temp) as reader:
                    verified = reader.read()
                    if reader.metadata.num_rows != obj.expected_rows or not verified.equals(obj.table):
                        raise ContractError("Parquet verification failed")
                    verify_observation(verified, day, expected=values)
                size = temp.stat().st_size
                os.replace(temp, path)
            finally:
                temp.unlink(missing_ok=True)
            context.add_output_metadata({
                "parquet_path": dg.MetadataValue.path(str(path)),
                "parquet_rows": obj.expected_rows,
                "source_publication_marker": values["source_publication_marker"],
                "payload_sha256": values["payload_sha256"],
                "digest_version": values["digest_version"],
                "is_empty": values["is_empty"],
                "ingested_at_utc": dg.MetadataValue.timestamp(lineage.ingested_at),
                "dagster_run_id": lineage.run_id,
                "file_size_bytes": size,
                "parquet_compression": "snappy",
            })

    def load_input(self, context: dg.InputContext) -> pa.Table:
        day = _partition_day(context)
        path = self.path_for(day)
        with pq.ParquetFile(path) as reader:
            table = reader.read()
        _validate(table, day)
        verify_observation(table, day)
        return table
