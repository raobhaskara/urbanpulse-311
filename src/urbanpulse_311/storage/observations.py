"""Single-host daily observation storage. Paths are relative to the configured data root."""

import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from ..contracts.bronze import Lineage
from ..contracts.manifest import (
    PART_NAME, PROJECTION_HASH, SCHEMA_HASH, decode_manifest, encode_manifest,
    part_metadata, verify_part,
)
from ..contracts.nyc311 import DATASET_ID, ContractError
from ..contracts.observation import encode_observation, observation

MANIFEST = "manifest.json"


def _id(value: str) -> str:
    if type(value) is str:
        try:
            parsed = UUID(value)
            if parsed.int and str(parsed) == value:
                return value
        except ValueError:
            pass
    raise ContractError("Expected canonical UUID")


def _day(day: date) -> str:
    if type(day) is not date:
        raise ContractError("Expected daily partition")
    return day.isoformat()


def _ordinary(path: Path) -> Path:
    if path.is_symlink() or path.is_junction():
        raise ContractError("Redirected storage path")
    return path


def _record(path: Path) -> dict[str, Any]:
    raw = _ordinary(path).read_bytes()
    try:
        obj = json.loads(raw)
        if type(obj) is dict and encode_observation(obj) == raw:
            return obj
    except (ValueError, RecursionError):
        pass
    raise ContractError("Invalid storage record")


def _write(path: Path, raw: bytes) -> None:
    with path.open("xb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())


def _atomic(path: Path, data: dict[str, Any], *, replace: bool = False) -> None:
    """Caller holds the operation and day locks. Only pointers may be replaced."""
    temp = path.with_name(f"{uuid4()}.tmp")
    try:
        _write(temp, encode_observation(data))
        if replace:
            os.replace(temp, _ordinary(path))
        else:
            if _ordinary(path).exists():
                raise ContractError("Record already exists")
            temp.rename(path)
    finally:
        temp.unlink(missing_ok=True)


@contextmanager
def _lock(path: Path, operation_id: str) -> Iterator[None]:
    try:
        stream = path.open("xb")
    except FileExistsError:
        raise ContractError("Storage reservation already locked") from None
    try:
        with stream:
            stream.write(encode_observation({"pid": os.getpid(), "operation_id": operation_id}))
        yield
    finally:
        path.unlink()


@dataclass(frozen=True)
class Snapshot:
    manifest: dict[str, Any]
    manifest_sha256: str
    table: pa.Table


@dataclass(frozen=True)
class _Pointer:
    observation_id: str
    generation: int
    digest: str

    def record(self, day: date) -> dict[str, Any]:
        return {
            "observation_id": self.observation_id, "generation": self.generation,
            "manifest_sha256": self.digest,
            "path": f"daily/{_day(day)}/{self.observation_id}/{MANIFEST}",
        }


class ObservationStore:
    """Explicit root only. No implicit connection to the active daily IO manager."""

    def __init__(self, data_root: Path) -> None:
        if not data_root.is_absolute() or ".." in data_root.parts:
            raise ContractError("Expected absolute data root")
        for parent in (data_root, *data_root.parents):
            _ordinary(parent)
            if parent.name.lower().startswith("onedrive") or (parent / ".git").exists():
                raise ContractError("Keep storage outside Git and OneDrive")
        for name in ("OneDrive", "OneDriveConsumer", "OneDriveCommercial"):
            folder = os.getenv(name)
            if folder and data_root.resolve().is_relative_to(Path(folder).resolve()):
                raise ContractError("Keep storage outside OneDrive")
        self.root = data_root / "bronze" / DATASET_ID

    def _path(self, *parts: str) -> Path:
        path = self.root.joinpath(*parts)
        for parent in reversed(path.parents):
            _ordinary(parent)
        return _ordinary(path)

    def _pointer_path(self, day: date) -> Path:
        return self._path("current", _day(day) + ".json")

    def _pointer(self, day: date) -> _Pointer | None:
        path = self._pointer_path(day)
        if not path.exists():
            return None
        doc = _record(path)
        generation = doc.get("generation")
        if type(generation) is not int or generation < 1:
            raise ContractError("Invalid pointer generation")
        pointer = _Pointer(_id(doc.get("observation_id")), generation, doc.get("manifest_sha256"))
        if pointer.record(day) != doc:
            raise ContractError("Invalid pointer path")
        return pointer

    def current_daily(self) -> Iterator[tuple[date, str, str]]:
        """Capture the promoted observation ID and manifest hash for each available day."""
        folder = self._path("current")
        if not folder.exists():
            return
        for path in sorted(folder.glob("*.json")):
            day = date.fromisoformat(path.stem)
            pointer = self._pointer(day)
            if path != self._pointer_path(day) or pointer is None:
                raise ContractError("Unexpected daily pointer")
            yield day, pointer.observation_id, pointer.digest

    def _read(self, directory: Path, day: date, oid: str) -> Snapshot:
        if {p.name for p in directory.iterdir()} != {MANIFEST, PART_NAME}:
            raise ContractError("Incomplete or unexpected observation files")
        raw = _ordinary(directory / MANIFEST).read_bytes()
        doc = decode_manifest(raw)
        if doc["observation_id"] != oid or doc["observation"]["partition_key"] != _day(day):
            raise ContractError("Observation path mismatch")
        table = verify_part(doc, _ordinary(directory / PART_NAME).read_bytes())
        return Snapshot(doc, sha256(raw).hexdigest(), table)

    def read(self, day: date, observation_id: str | None = None) -> Snapshot:
        """Resolve current once, or pin an immutable ID for historical reads."""
        pointer = None
        if observation_id is None:
            pointer = self._pointer(day)
            if pointer is None:
                raise FileNotFoundError("No current observation")
            observation_id = pointer.observation_id
        directory = self._path("daily", _day(day), _id(observation_id))
        snapshot = self._read(directory, day, observation_id)
        # A pinned historical read has no pointer to authenticate the manifest.
        operation = snapshot.manifest["operation_id"]
        seal = _record(self._path("operations", operation, "seal.json"))
        if seal.get("sha256") != snapshot.manifest_sha256:
            raise ContractError("Sealed manifest checksum mismatch")
        if pointer and snapshot.manifest_sha256 != pointer.digest:
            raise ContractError("Current manifest checksum mismatch")
        return snapshot

    @contextmanager
    def reserve(
        self, day: date, operation_id: str, *, promote: bool = True, existing_only: bool = False,
    ) -> Iterator["Reservation"]:
        """Supply a fresh UUID per intentional read and the same UUID on retries."""
        key = _day(day)
        operation = self._path("operations", _id(operation_id))
        if type(promote) is not bool:
            raise ContractError("Invalid promotion policy")
        if existing_only and not _ordinary(operation / "intent.json").is_file():
            raise ContractError("Unknown recovery operation")
        operation.mkdir(parents=True, exist_ok=True)
        current = self._pointer_path(day)
        current.parent.mkdir(parents=True, exist_ok=True)
        with _lock(current.with_suffix(".lock"), operation_id), _lock(
            operation / "operation.lock", operation_id
        ):
            pointer = self._pointer(day)
            intent = _ordinary(operation / "intent.json")
            base = {"operation_id": operation_id, "day": key, "promote": promote}
            if not intent.exists():
                if existing_only:
                    raise ContractError("Missing recovery intent")
                if (operation / "seal.json").exists():
                    raise ContractError("Missing original intent")
                _atomic(intent, {**base, "observation_id": str(uuid4()),
                                 "generation": pointer.generation if pointer else 0})
            data = _record(intent)
            oid = _id(data.get("observation_id"))
            generation = data.get("generation")
            if (type(generation) is not int or generation < 0 or type(data.get("promote")) is not bool
                    or data != {**base, "observation_id": oid, "generation": generation}):
                raise ContractError("Conflicting publication intent")
            reservation = Reservation(self, day, operation_id, oid, generation, promote)
            reservation._active = True
            try:
                yield reservation
            finally:
                reservation._active = False


class Reservation:
    """One operation, held across recovery, optional extraction and publication."""

    def __init__(self, store: ObservationStore, day: date, operation_id: str,
                 oid: str, generation: int, promote: bool) -> None:
        self.store = store
        self.day = day
        self.operation_id = operation_id
        self.observation_id = oid
        self._generation = generation
        self._promote = promote
        self._active = False
        self._seal = store._path("operations", operation_id, "seal.json")
        self._destination = store._path("daily", _day(day), oid)

    def _check(self, empty: bool = False) -> _Pointer | None:
        if not self._active:
            raise RuntimeError("Reservation has expired")
        if not self._promote:
            return None
        pointer = self.store._pointer(self.day)
        if pointer and pointer.observation_id == self.observation_id:
            if pointer.generation != self._generation + 1:
                raise ContractError("Unexpected promotion generation")
            return pointer
        if (pointer.generation if pointer else 0) != self._generation:
            raise ContractError("Stale pointer generation")
        if pointer and empty:
            current = self.store.read(self.day)
            if current.table.num_rows:
                raise ContractError("Empty observation cannot replace nonempty day")
        return pointer

    def recover(self) -> Snapshot | None:
        """Call before extraction. Finish a sealed publication without a new API read."""
        pointer = self._check()
        already_current = pointer and pointer.observation_id == self.observation_id
        if not self.store._path("operations", self.operation_id, "seal.json").exists():
            if _ordinary(self._destination).exists() or already_current:
                raise ContractError("Observation without a seal")
            return None
        seal = _record(self._seal)
        attempt = _id(seal.get("attempt"))
        if set(seal) != {"attempt", "sha256"}:
            raise ContractError("Invalid seal")
        destination = self.store._path("daily", _day(self.day), self.observation_id)
        if not destination.exists():
            staged = self.store._path("staging", self.observation_id, attempt)
            prepared = self.store._read(staged, self.day, self.observation_id)
            if (prepared.manifest_sha256 != seal["sha256"]
                    or prepared.manifest["operation_id"] != self.operation_id):
                raise ContractError("Staging conflict")
            destination.parent.mkdir(parents=True, exist_ok=True)
            staged.rename(destination)
        snapshot = self.store.read(self.day, self.observation_id)
        if (snapshot.manifest_sha256 != seal["sha256"]
                or snapshot.manifest["operation_id"] != self.operation_id):
            raise ContractError("Committed observation conflict")
        if already_current and pointer.digest != snapshot.manifest_sha256:
            raise ContractError("Current manifest checksum mismatch")
        if self._promote and not already_current:
            self._check(not snapshot.table.num_rows)
            if pointer:
                self.store.read(self.day)  # Never silently bypass a corrupt current version.
            new = _Pointer(self.observation_id, self._generation + 1, snapshot.manifest_sha256)
            _atomic(self.store._pointer_path(self.day), new.record(self.day), replace=True)
        return snapshot

    def publish(
        self, table: pa.Table, lineage: Lineage, marker: int, provenance: dict[str, Any],
        *, expected_rows: int, final_count: int, empty_approved_for: date | None = None,
    ) -> Snapshot:
        """Accept validated extraction evidence. Imports and historical replay stay unpromoted."""
        if not self._active:
            raise RuntimeError("Reservation has expired")
        if (lineage.start != self.day or type(expected_rows) is not int
                or type(final_count) is not int or expected_rows != table.num_rows
                or final_count != expected_rows):
            raise ContractError("Partition or count mismatch")
        if (not expected_rows or empty_approved_for is not None) and empty_approved_for != self.day:
            raise ContractError("Expected exact empty-day approval")
        if provenance.get("origin") == "import" and self._promote:
            raise ContractError("Imports require explicit later promotion")
        current = self._check(not expected_rows)
        if current and current.observation_id == self.observation_id and not self._seal.exists():
            raise ContractError("Current observation without a seal")
        obs = observation(table, lineage, marker)
        metadata = part_metadata(obs, self.observation_id)
        if self.store._path("operations", self.operation_id, "seal.json").exists():
            seal = _record(self._seal)
            directory = self.store._path("daily", _day(self.day), self.observation_id)
            if not directory.exists():
                directory = self.store._path("staging", self.observation_id, _id(seal.get("attempt")))
            prior = self.store._read(directory, self.day, self.observation_id)
            if (prior.manifest["observation"] != obs
                    or encode_observation(prior.manifest["provenance"]) != encode_observation(provenance)
                    or not prior.table.equals(table)):
                raise ContractError("Conflicting retry")
            return self._finish()
        if _ordinary(self._destination).exists():
            raise ContractError("Unexpected observation destination")

        attempt = str(uuid4())
        stage = self.store._path("staging", self.observation_id, attempt)
        stage.mkdir(parents=True)
        parquet = stage / PART_NAME
        with parquet.open("xb") as stream:
            pq.write_table(table.replace_schema_metadata(metadata), stream, compression="snappy")
            stream.flush()
            os.fsync(stream.fileno())
        manifest = encode_manifest({
            "manifest_version": 1, "mode": "daily", "schema_sha256": SCHEMA_HASH,
            "projection_sha256": PROJECTION_HASH, "observation_id": self.observation_id,
            "operation_id": self.operation_id, "published_at_utc": datetime.now(UTC).isoformat(),
            "observation": obs, "provenance": provenance,
            "parts": [{"ordinal": 0, "path": PART_NAME, "size_bytes": parquet.stat().st_size,
                       "row_count": expected_rows, "file_sha256": sha256(parquet.read_bytes()).hexdigest()}],
        })
        _write(stage / MANIFEST, manifest)
        verified = self.store._read(stage, self.day, self.observation_id)
        if not verified.table.equals(table) or verified.manifest_sha256 != sha256(manifest).hexdigest():
            raise ContractError("Staged content mismatch")
        _atomic(self._seal, {"attempt": attempt, "sha256": verified.manifest_sha256})
        return self._finish()

    def _finish(self) -> Snapshot:
        snapshot = self.recover()
        if snapshot is None:
            raise ContractError("Missing publication seal")
        return snapshot
