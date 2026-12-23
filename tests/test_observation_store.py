"""Offline storage and interruption tests, isolated under pytest's temporary root."""

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pytest

from urbanpulse_311.contracts.bronze import SCHEMA, Lineage, build_page
from urbanpulse_311.contracts.manifest import PART_NAME
from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.storage import observations as storage
from urbanpulse_311.storage.observations import ObservationStore, Reservation, Snapshot

DAY = date(2024, 12, 11)
RUN = Lineage(DAY, DAY + timedelta(days=1), datetime(2024, 12, 12, tzinfo=UTC), str(uuid4()))
LIVE = {"origin": "live", "marker_before": 12, "marker_after": 12,
        "query_sha256": "b" * 64, "page_count": 1}
ROW = {"unique_key": "0001", "created_date": "2024-12-11T01:00:00",
       ":updated_at": "2024-12-12T01:00:00Z"}
TABLE = pa.Table.from_batches([build_page([ROW], RUN).batch])


@pytest.fixture
def store(tmp_path: Path) -> ObservationStore:
    return ObservationStore(tmp_path)


def publish(res: Reservation, **changes) -> Snapshot:
    options = dict(table=TABLE, lineage=RUN, marker=12, provenance=LIVE,
                   expected_rows=1, final_count=1)
    return res.publish(**(options | changes))


def empty(res: Reservation, approval: date | None) -> Snapshot:
    return publish(res, table=SCHEMA.empty_table(), expected_rows=0, final_count=0,
                   provenance=LIVE | {"page_count": 0}, empty_approved_for=approval)


def commit(store: ObservationStore) -> str:
    with store.reserve(DAY, str(uuid4())) as res:
        publish(res)
        return res.observation_id


def test_independent_polls_and_pinned_reads(store: ObservationStore) -> None:
    with pytest.raises(FileNotFoundError):
        store.read(DAY)
    first = commit(store)
    before = store.read(DAY)
    second = commit(store)
    assert first != second
    assert store.read(DAY).manifest["observation_id"] == second
    assert store.read(DAY, first).manifest_sha256 == before.manifest_sha256
    assert store.read(DAY, first).table.equals(TABLE)
    assert len(list((store.root / "daily").rglob("manifest.json"))) == 2


def test_repeat_and_conflicting_publish(store: ObservationStore) -> None:
    op = str(uuid4())
    with store.reserve(DAY, op) as res:
        assert res.recover() is None
        published = publish(res)
    pointer = store.root / "current" / f"{DAY}.json"
    previous = pointer.read_bytes()
    with ObservationStore(store.root.parent.parent).reserve(DAY, op) as retry:
        assert retry.recover().manifest == published.manifest
        assert publish(retry).manifest == published.manifest
        with pytest.raises(ContractError, match="Conflicting retry"):
            publish(retry, provenance=LIVE | {"query_sha256": "c" * 64})
    assert pointer.read_bytes() == previous
    with pytest.raises(RuntimeError):
        res.recover()


def test_operation_and_day_locks(store: ObservationStore) -> None:
    op = str(uuid4())
    with store.reserve(DAY, op):
        with pytest.raises(ContractError, match="locked"), store.reserve(DAY, str(uuid4())):
            pytest.fail()
        with pytest.raises(ContractError, match="locked"), store.reserve(RUN.end, op):
            pytest.fail()
    with pytest.raises(ContractError, match="intent"), store.reserve(RUN.end, op):
        pytest.fail()
    with pytest.raises(ContractError, match="intent"), store.reserve(DAY, op, promote=False):
        pytest.fail()


def test_stale_recovery_cannot_rewind(store: ObservationStore) -> None:
    op = str(uuid4())
    with store.reserve(DAY, op) as res:
        publish(res)
    latest = commit(store)
    with store.reserve(DAY, op) as retry, pytest.raises(ContractError, match="Stale"):
        retry.recover()
    assert store.read(DAY).manifest["observation_id"] == latest


def test_import_and_replay_stay_pinned(store: ObservationStore) -> None:
    current = commit(store)
    imported = {"origin": "import", "root": "recovery", "original_path": "copy.parquet",
                "original_sha256": "a" * 64, "marker_source": "dagster_event",
                "missing_history_reason": "Original page count unavailable"}
    with store.reserve(DAY, str(uuid4())) as res, pytest.raises(ContractError):
        publish(res, provenance=imported)
    for source in (LIVE, imported):
        with store.reserve(DAY, str(uuid4()), promote=False) as res:
            publish(res, provenance=source)
        assert store.read(DAY, res.observation_id).manifest["provenance"] == source
        assert store.read(DAY).manifest["observation_id"] == current


def test_empty_approval_and_protection(store: ObservationStore) -> None:
    with store.reserve(DAY, str(uuid4())) as res:
        for bad in (None, RUN.end):
            with pytest.raises(ContractError):
                empty(res, bad)
        assert empty(res, DAY).table.num_rows == 0
    assert store.read(DAY).table.num_rows == 0
    commit(store)
    with store.reserve(DAY, str(uuid4())) as res, pytest.raises(ContractError, match="nonempty"):
        empty(res, DAY)
    assert store.read(DAY).table.num_rows == 1


@pytest.mark.parametrize("changes", [
    {"expected_rows": 2}, {"final_count": 0}, {"expected_rows": True},
    {"marker": 13}, {"provenance": LIVE | {"marker_after": 14}},
])
def test_bad_evidence_cannot_publish(store: ObservationStore, changes: dict) -> None:
    with store.reserve(DAY, str(uuid4())) as res, pytest.raises(ContractError):
        publish(res, **changes)
    assert not (store.root / "daily").exists()


def interrupt(*args, **kwargs) -> None:
    raise OSError("simulated interruption")


@pytest.mark.parametrize("boundary", ["parquet", "manifest", "directory", "pointer"])
def test_restart_at_publication_boundaries(
    store: ObservationStore, monkeypatch: pytest.MonkeyPatch, boundary: str,
) -> None:
    prior = commit(store)
    op = str(uuid4())
    original_rename = Path.rename
    original_write = storage._write

    def rename(path: Path, target: Path) -> Path:
        if path.is_dir():
            interrupt()
        return original_rename(path, target)

    def write(path: Path, raw: bytes) -> None:
        if path.name == storage.MANIFEST:
            interrupt()
        original_write(path, raw)

    with store.reserve(DAY, op) as res, monkeypatch.context() as patch:
        if boundary == "parquet":
            patch.setattr(storage.pq, "write_table", interrupt)
        elif boundary == "manifest":
            patch.setattr(storage, "_write", write)
        elif boundary == "directory":
            patch.setattr(Path, "rename", rename)
        else:
            patch.setattr(storage.os, "replace", interrupt)
        with pytest.raises(OSError, match="simulated"):
            publish(res)
    assert store.read(DAY).manifest["observation_id"] == prior
    restarted = ObservationStore(store.root.parent.parent)
    with restarted.reserve(DAY, op) as retry:
        assert retry.observation_id == res.observation_id
        recovered = retry.recover()
        if boundary in ("parquet", "manifest"):
            assert recovered is None
            publish(retry)
        else:
            assert recovered.table.equals(TABLE)
    assert restarted.read(DAY).manifest["observation_id"] == res.observation_id
    assert len(list((store.root / "daily").rglob("manifest.json"))) == 2


@pytest.mark.parametrize("file", [PART_NAME, "manifest.json", "extra"])
def test_reject_damaged_directory(store: ObservationStore, file: str) -> None:
    oid = commit(store)
    (store.root / "daily" / str(DAY) / oid / file).write_bytes(b"damage")
    with pytest.raises(ContractError):
        store.read(DAY)


def test_corrupt_pointer_does_not_fall_back(store: ObservationStore) -> None:
    oid = commit(store)
    path = store.root / "current" / f"{DAY}.json"
    path.write_bytes(path.read_bytes().replace(b"daily/", b"../"))
    with pytest.raises(ContractError):
        store.read(DAY)
    assert store.read(DAY, oid).table.equals(TABLE)


@pytest.mark.parametrize("value", ["../escape", "C:/x", "", "0" * 32])
def test_untrusted_identifiers(store: ObservationStore, value: str) -> None:
    with pytest.raises(ContractError), store.reserve(DAY, value):
        pytest.fail()
    with pytest.raises(ContractError):
        store.read(DAY, value)


def test_storage_root_guard(tmp_path: Path) -> None:
    (tmp_path / ".git").mkdir()
    for root in (Path("relative"), tmp_path / "data", tmp_path / "OneDrive"):
        with pytest.raises(ContractError):
            ObservationStore(root)


def test_pinned_manifest_tampering(store: ObservationStore) -> None:
    oid = commit(store)
    commit(store)
    path = store.root / "daily" / str(DAY) / oid / "manifest.json"
    # Valid JSON and unchanged Parquet, but different query evidence.
    path.write_bytes(path.read_bytes().replace(b"b" * 64, b"c" * 64))
    with pytest.raises(ContractError, match="Sealed manifest"):
        store.read(DAY, oid)


def test_corrupt_sealed_staging_is_never_promoted(
    store: ObservationStore, monkeypatch: pytest.MonkeyPatch,
) -> None:
    current = commit(store)
    op = str(uuid4())
    original = Path.rename

    def rename(path: Path, target: Path) -> Path:
        if path.is_dir():
            interrupt()
        return original(path, target)

    with store.reserve(DAY, op) as res, monkeypatch.context() as patch:
        patch.setattr(Path, "rename", rename)
        with pytest.raises(OSError):
            publish(res)
    stage = store.root / "staging" / res.observation_id
    next(stage.rglob(PART_NAME)).write_bytes(b"broken")
    with store.reserve(DAY, op) as retry, pytest.raises(ContractError):
        retry.recover()
    assert store.read(DAY).manifest["observation_id"] == current
    assert not (store.root / "daily" / str(DAY) / res.observation_id).exists()


def test_stale_lock_is_never_removed_automatically(store: ObservationStore) -> None:
    op = str(uuid4())
    commit(store)
    lock = store.root / "current" / f"{DAY}.lock"
    lock.write_bytes(b"unknown owner")
    with pytest.raises(ContractError, match="locked"), store.reserve(DAY, op):
        pytest.fail()
    assert lock.read_bytes() == b"unknown owner"
