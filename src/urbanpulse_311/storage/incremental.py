"""Serialize incremental publication and recover the filesystem-to-SQLite handoff."""

import os
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from hashlib import file_digest, sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq

from ..contracts.bronze import VERSION
from ..contracts.nyc311 import DATASET_ID, ContractError
from ..contracts.observation import encode_observation
from ..extraction.incremental import PROJECTION, extract_updates
from ..resources.socrata import SocrataResource
from .checkpoints import Checkpoints, CommittedUpdate, Scan, committed_updates
from .observations import ObservationStore, _atomic, _id, _lock, _ordinary, _record, _write

PART = "part-00000.parquet"


def _digest(path: Path) -> str:
    with _ordinary(path).open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def _scan_end(doc: dict) -> datetime | None:
    if doc["manifest_version"] == 1 and "end_utc" not in doc:
        return None
    if doc["manifest_version"] != 2 or not isinstance(doc.get("end_utc"), str):
        raise ContractError("Invalid incremental manifest version or cutoff")
    end = datetime.fromisoformat(doc["end_utc"])
    if end.utcoffset() != timedelta(0) or datetime.fromisoformat(doc["source_max"]) >= end:
        raise ContractError("Invalid incremental upper bound")
    return end


def _verify(directory: Path, digest: str, oid: str) -> dict:
    if {item.name for item in _ordinary(directory).iterdir()} != {PART, "manifest.json"}:
        raise ContractError("Incomplete incremental observation")
    manifest = directory / "manifest.json"
    if _digest(manifest) != digest:
        raise ContractError("Incremental manifest checksum mismatch")
    doc = _record(manifest)
    _scan_end(doc)
    part = directory / PART
    if (doc["observation_id"] != oid or doc["dataset_id"] != DATASET_ID
            or doc["mode"] != "incremental"
            or doc["contract_version"] != VERSION or _digest(part) != doc["part_sha256"]
            or part.stat().st_size != doc["file_bytes"]):
        raise ContractError("Invalid incremental identity or Parquet checksum")
    with pq.ParquetFile(part) as reader:
        if (reader.schema_arrow != PROJECTION or reader.metadata.num_rows != doc["rows"]
                or reader.num_row_groups != doc["data_pages"] or doc["rows"] <= 0):
            raise ContractError("Unexpected incremental Parquet structure")
        last = reader.read_row_group(reader.num_row_groups - 1, columns=[":updated_at"])
        if datetime.fromisoformat(last[0][-1].as_py()) != datetime.fromisoformat(doc["source_max"]):
            raise ContractError("Inconsistent incremental maximum")
    return doc


def _verified_manifest(store: ObservationStore, commit: CommittedUpdate) -> dict:
    """Bind the verified immutable files to their SQLite predecessor and scan plan."""
    oid = _id(commit.observation_id)
    directory = store._path("incremental", oid)
    doc = _verify(directory, commit.manifest_sha256, oid)
    scan = commit.scan
    expected = {
        "generation": scan.generation, "floor": scan.floor.isoformat(),
        "start": scan.start.isoformat(), "lookback_minutes": scan.lookback_minutes,
        "previous": scan.watermark.isoformat() if scan.watermark else None,
        "source_max": commit.source_max.isoformat(),
    }
    if _scan_end(doc) != commit.end or any(doc.get(key) != value for key, value in expected.items()):
        raise ContractError("Incremental manifest and checkpoint disagree")
    return doc


def read_committed(store: ObservationStore, commit: CommittedUpdate) -> pa.Table:
    _verified_manifest(store, commit)
    return pq.read_table(store._path("incremental", commit.observation_id, PART), partitioning=None)


def _verify_latest(store: ObservationStore, scan: Scan) -> dict | None:
    """Validate the ledger and latest publication before any fresh source read."""
    commits = committed_updates(store)
    if len(commits) != scan.generation:
        raise ContractError("Incremental checkpoint changed during planning")
    return _verified_manifest(store, commits[-1]) if commits else None


def _recent_publication(doc: dict, scan: Scan) -> tuple[int, str] | None:
    """Only verified publications qualify for the optional metadata-only check."""
    age = datetime.now(UTC) - datetime.fromisoformat(doc["ingested_at_utc"])
    if timedelta(0) <= age < timedelta(days=1) and doc["lookback_minutes"] == scan.lookback_minutes:
        return doc["publication"], doc["schema_report"]["fingerprint"]
    return None


def _finish(folder: Path, checkpoints: Checkpoints, recovered: bool) -> dict:
    pending = folder / "pending.json"
    intent = _record(pending)
    oid = _id(intent["observation_id"])
    digest = intent["manifest_sha256"]
    dest = _ordinary(folder / oid)
    staged = _ordinary(folder / (oid + ".ready"))
    if not dest.exists():
        if recovered:
            _verify(staged, digest, oid)
        staged.rename(dest)
    doc = _verify(dest, digest, oid)
    scan = Scan(
        datetime.fromisoformat(doc["floor"]), doc["generation"],
        datetime.fromisoformat(doc["previous"]) if doc["previous"] else None,
        doc["lookback_minutes"],
    )
    if ((checkpoints.floor is not None and scan.floor != checkpoints.floor)
            or doc["start"] != scan.start.isoformat()):
        raise ContractError("Recovery plan mismatch")
    # The current launch may have a different overlap. Replay the original plan.
    original = Checkpoints(checkpoints.path.parent.parent, scan.floor, scan.lookback_minutes)
    original.commit_verified(scan, UUID(oid), digest, datetime.fromisoformat(doc["source_max"]),
                             end=_scan_end(doc))
    watermark = original.plan().watermark
    pending.unlink()
    return {**doc, "manifest_sha256": digest, "recovered": recovered,
            "watermark": watermark.isoformat()}


def publish_updates(
    store: ObservationStore, resource: SocrataResource, run_id: str, floor: datetime | None,
    *, lookback_minutes: int = 60, page_size: int = 1000, deadline_seconds: float = 300,
    allow_publication_skip: bool = False, force_refresh: bool = False,
) -> dict:
    """Recover a pending operation or publish one scan. Only the ledger authorizes consumption."""
    oid = _id(run_id)
    checkpoints = Checkpoints(store.root.parent.parent, floor, lookback_minutes)
    folder = store._path("incremental")
    folder.mkdir(parents=True, exist_ok=True)
    with _lock(_ordinary(folder / "writer.lock"), oid):
        pending = _ordinary(folder / "pending.json")
        if pending.exists():
            return _finish(folder, checkpoints, True)
        scan = checkpoints.plan()
        end = datetime.now(UTC).replace(microsecond=0)
        latest = _verify_latest(store, scan)
        recent = None
        if latest is not None and allow_publication_skip and not force_refresh:
            recent = _recent_publication(latest, scan)
        dest = _ordinary(folder / oid)
        ready = _ordinary(folder / (oid + ".ready"))
        if dest.exists() or ready.exists():
            raise ContractError("Incremental observation already exists")
        with TemporaryDirectory(dir=folder, prefix=".stage-") as temp:
            stage = Path(temp)
            part = stage / PART
            with part.open("xb") as stream:
                with pq.ParquetWriter(stream, PROJECTION, compression="zstd") as writer:
                    result = extract_updates(
                        resource, scan, writer.write_batch, end=end, page_size=page_size,
                        deadline_seconds=deadline_seconds, recent_publication=recent,
                    )
                stream.flush()
                os.fsync(stream.fileno())
            previous = scan.watermark.isoformat() if scan.watermark else None
            metrics = {
                **asdict(result), "source_max": result.source_max.isoformat() if result.source_max else None,
                "start": scan.start.isoformat(), "end_utc": end.isoformat(), "floor": scan.floor.isoformat(),
                "generation": scan.generation, "previous": previous,
                "lookback_minutes": scan.lookback_minutes, "page_size": page_size,
            }
            if result.source_max is None:
                return {**metrics, "watermark": previous, "recovered": False}
            doc = {
                **metrics, "manifest_version": 2, "contract_version": VERSION,
                "dataset_id": DATASET_ID, "mode": "incremental", "observation_id": oid,
                "ingested_at_utc": datetime.now(UTC).isoformat(),
                "file_bytes": part.stat().st_size, "part_sha256": _digest(part),
            }
            raw = encode_observation(doc)
            _write(stage / "manifest.json", raw)
            digest = sha256(raw).hexdigest()
            _verify(stage, digest, oid)
            stage.rename(ready)
        _atomic(pending, {"observation_id": oid, "manifest_sha256": digest})
        return _finish(folder, checkpoints, False)
