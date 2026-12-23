import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier
from uuid import uuid4

import pytest

from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.storage.checkpoints import Checkpoints

FLOOR = datetime(2026, 12, 15, tzinfo=UTC)
HIGH = datetime(2026, 12, 20, 9, 47, 0, 123000, tzinfo=UTC)
HASH = "a" * 64


def test_restart_overlap_and_replay(tmp_path):
    store = Checkpoints(tmp_path, FLOOR)
    initial = store.plan()
    assert initial.start == FLOOR and initial.watermark is None
    oid = uuid4()
    store.commit_verified(initial, oid, HASH, HIGH)
    reopened = Checkpoints(tmp_path, FLOOR)
    scan = reopened.plan()
    assert scan.start == HIGH - timedelta(hours=1)
    assert scan.watermark == HIGH
    # Empty scans produce no publication. A nonempty overlap may contain only older rows.
    assert reopened.plan() == scan
    reopened.commit_verified(scan, uuid4(), HASH, scan.start)
    reopened.commit_verified(initial, oid, HASH, HIGH)
    assert reopened.plan().generation == 2
    assert reopened.plan().watermark == HIGH
    with pytest.raises(ContractError):
        reopened.commit_verified(initial, oid, "b" * 64, HIGH)
    with pytest.raises(ContractError):
        Checkpoints(tmp_path, HIGH).plan()


def test_config_and_floor(tmp_path):
    store = Checkpoints(tmp_path, FLOOR, 15)
    store.commit_verified(store.plan(), uuid4(), HASH, FLOOR + timedelta(minutes=2))
    assert store.plan().start == FLOOR
    store.commit_verified(store.plan(), uuid4(), HASH, HIGH)
    assert store.plan().start == HIGH - timedelta(minutes=15)
    with pytest.raises(ContractError):
        Checkpoints(tmp_path, FLOOR, -1)


@pytest.mark.parametrize("maximum", [FLOOR - timedelta(seconds=1), HIGH.replace(tzinfo=None)])
def test_invalid_maximum(tmp_path, maximum):
    store = Checkpoints(tmp_path, FLOOR)
    with pytest.raises(ContractError):
        store.commit_verified(store.plan(), uuid4(), HASH, maximum)
    assert store.plan().watermark is None


def test_two_writers(tmp_path):
    barrier = Barrier(2)
    store = Checkpoints(tmp_path, FLOOR)

    def writer(_):
        scan = store.plan()
        barrier.wait(timeout=10)
        try:
            store.commit_verified(scan, uuid4(), HASH, HIGH)
        except ContractError:
            return False
        return True

    with ThreadPoolExecutor(2) as pool:
        assert sum(pool.map(writer, range(2))) == 1
    assert store.plan().generation == 1


def test_failure_then_retry_and_restore(tmp_path):
    store = Checkpoints(tmp_path, FLOOR)
    scan = store.plan()
    oid = uuid4()
    with sqlite3.connect(store.path) as db:
        db.execute("""CREATE TRIGGER fail BEFORE INSERT ON incremental_commits
                      BEGIN SELECT RAISE(ABORT, 'disk failure'); END""")
        with pytest.raises(sqlite3.IntegrityError):
            store.commit_verified(scan, oid, HASH, HIGH)
        assert store.plan() == scan
        db.execute("DROP TRIGGER fail")
    db.close()
    store.commit_verified(scan, oid, HASH, HIGH)
    restored = Checkpoints(tmp_path / "restore", FLOOR)
    restored.plan()
    with sqlite3.connect(store.path) as source, sqlite3.connect(restored.path) as target:
        source.backup(target)
    source.close()
    target.close()
    assert restored.plan() == store.plan()
