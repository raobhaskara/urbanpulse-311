"""Local, single-day publication for the NYC 311 Bronze contract."""

import os
from contextlib import ExitStack
from datetime import date, datetime, timedelta
from pathlib import Path

import dagster as dg
import pyarrow as pa
import pyarrow.compute as pc

from ..contracts.bronze import SCHEMA, VERSION
from ..contracts.manifest import PART_NAME
from ..contracts.nyc311 import DATASET_ID, ContractError
from ..extraction.nyc311 import Extraction
from ..partitions import nyc311_daily_partitions
from ..storage.observations import MANIFEST, ObservationStore, Reservation, Snapshot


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
    """Publish one verified observation per daily extraction."""

    data_root: str | None = None
    _version: Reservation | None = None
    _recovered: Snapshot | None = None
    _active_run: str | None = None
    _cleanup: ExitStack | None = None

    def reserve_for_run(
        self, day: date, run_id: str, recovery_operation_id: str | None = None,
    ) -> Snapshot | None:
        """Keep the lock through output handling, including a failed write."""
        if self._cleanup is not None:
            raise RuntimeError("A Bronze window is already reserved")
        with ExitStack() as stack:
            operation = run_id if recovery_operation_id is None else recovery_operation_id
            version = stack.enter_context(self.observation_store().reserve(
                day, operation, existing_only=recovery_operation_id is not None,
            ))
            snapshot = version.recover()
            if recovery_operation_id is not None and snapshot is None:
                raise ContractError("No sealed attempt. Start a new intentional run to extract.")
            self._version = version
            self._recovered = snapshot
            self._active_run = run_id
            self._cleanup = stack.pop_all()
        return self._recovered

    def teardown_after_execution(self, context: dg.InitResourceContext) -> None:
        if self._cleanup is not None:
            self._cleanup.close()
            self._cleanup = None
            self._version = None
            self._recovered = None
            self._active_run = None

    def _data_root(self) -> Path:
        setting = self.data_root or os.getenv("URBANPULSE_DATA_ROOT")
        root = Path(setting).expanduser() if setting else Path.home() / "urbanpulse_runtime" / "data"
        if not root.is_absolute():
            raise ValueError("Expected absolute data root")
        return root

    def observation_store(self) -> ObservationStore:
        return ObservationStore(self._data_root())

    def _version_output(
        self, context: dg.OutputContext, day: date, obj: Extraction | Snapshot,
    ) -> None:
        version = self._version
        if (version is None or version.day != day
                or self._active_run != context.run_id):
            raise ContractError("Immutable output requires the matching active reservation")
        if isinstance(obj, Snapshot):
            if obj is not self._recovered:
                raise ContractError("Unexpected recovered observation")
            snapshot = obj
        else:
            if self._recovered is not None or obj.final_count is None:
                raise ContractError("Expected verified extraction evidence")
            snapshot = version.publish(
                obj.table, obj.lineage, obj.publication, {
                    "origin": "live", "marker_before": obj.publication,
                    "marker_after": obj.final_marker, "page_count": obj.pages,
                    "query_sha256": obj.query_sha256,
                },
                expected_rows=obj.expected_rows, final_count=obj.final_count,
                empty_approved_for=obj.empty_approved_for,
            )
        doc = snapshot.manifest
        obs = doc["observation"]
        directory = version.store.root / "daily" / day.isoformat() / version.observation_id
        context.add_output_metadata({
            "observation_id": version.observation_id,
            "operation_id": version.operation_id,
            "manifest_path": dg.MetadataValue.path(str(directory / MANIFEST)),
            "manifest_sha256": snapshot.manifest_sha256,
            "parquet_path": dg.MetadataValue.path(str(directory / PART_NAME)),
            "parquet_rows": obs["row_count"],
            "file_size_bytes": doc["parts"][0]["size_bytes"],
            "file_sha256": doc["parts"][0]["file_sha256"],
            "parquet_compression": "snappy",
            "payload_sha256": obs["payload_sha256"],
            "digest_version": obs["digest_version"],
            "source_publication_marker": obs["source_publication_marker"],
            "is_empty": obs["is_empty"],
            "ingested_at_utc": dg.MetadataValue.timestamp(
                datetime.fromisoformat(obs["ingested_at_utc"])
            ),
            "dagster_run_id": obs["dagster_run_id"],
            "materialization_run_id": context.run_id,
            "recovered": isinstance(obj, Snapshot),
            "is_current": True,
        })

    def handle_output(self, context: dg.OutputContext, obj: Extraction | Snapshot) -> None:
        day = _partition_day(context)
        if isinstance(obj, Snapshot):
            return self._version_output(context, day, obj)
        lineage = obj.lineage
        if lineage.start != day or lineage.end != day + timedelta(days=1):
            raise ContractError("Source window does not match output partition")
        if lineage.run_id != context.run_id:
            raise ContractError("Output run mismatch")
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

        return self._version_output(context, day, obj)

    def load_input(self, context: dg.InputContext) -> pa.Table:
        day = _partition_day(context)
        metadata = context.definition_metadata or {}
        pin = metadata.get("observation_id")
        if "observation_id" in metadata and not isinstance(pin, str):
            raise ContractError("Expected a text observation ID")
        return self.observation_store().read(day, pin).table
