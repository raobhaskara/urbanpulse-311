"""Single-host NYC 311 incremental checkpoint. Only verified publications enter this ledger."""

import re
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Iterator
from uuid import UUID

from ..contracts.nyc311 import ContractError
from .observations import ObservationStore


def _utc(value: datetime) -> str:
    if not isinstance(value, datetime) or value.utcoffset() != timedelta(0):
        raise ContractError("Expected UTC source timestamp")
    return value.isoformat(timespec="microseconds")


@dataclass(frozen=True)
class Scan:
    floor: datetime
    generation: int
    watermark: datetime | None
    lookback_minutes: int

    @property
    def start(self) -> datetime:
        if self.watermark is None:
            return self.floor
        return max(self.floor, self.watermark - timedelta(minutes=self.lookback_minutes))


@dataclass(frozen=True)
class CommittedUpdate:
    observation_id: str
    manifest_sha256: str
    scan: Scan
    source_max: datetime
    end: datetime | None = None


def _bounded_schema(db: sqlite3.Connection) -> bool:
    version = db.execute("PRAGMA user_version").fetchone()[0]
    columns = [row[1] for row in db.execute("PRAGMA table_info(incremental_commits)")]
    if version not in (0, 1, 2) or ("end_utc" in columns) != (version == 2):
        raise ContractError("Unsupported incremental checkpoint schema")
    return version == 2


def committed_updates(store: ObservationStore) -> list[CommittedUpdate]:
    """Capture committed generations in one read-only query, without initializing a ledger."""
    folder = store.root.parent.parent / "control"
    path = folder / "nyc311.sqlite"
    for entry in (folder, path):
        if entry.is_symlink() or entry.is_junction():
            raise ContractError("Redirected checkpoint storage")
    if not path.exists():
        return []
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        end_column = "end_utc" if _bounded_schema(db) else "NULL"
        rows = db.execute(f"""
            SELECT generation, observation_id, manifest_sha256, floor, start_utc,
                   lookback_minutes, source_max, watermark, {end_column}
            FROM incremental_commits ORDER BY generation
        """).fetchall()
    commits: list[CommittedUpdate] = []
    watermark = None
    for generation, oid, digest, floor, start, overlap, maximum, saved, cutoff in rows:
        scan = Scan(datetime.fromisoformat(floor), len(commits), watermark, overlap)
        observed = datetime.fromisoformat(maximum)
        end = datetime.fromisoformat(cutoff) if cutoff is not None else None
        if end is not None and (_utc(end) != cutoff or observed >= end):
            raise ContractError("Invalid checkpoint upper bound")
        if (generation != scan.generation + 1 or _utc(scan.floor) != floor
                or (commits and scan.floor != commits[0].scan.floor)
                or type(overlap) is not int or overlap < 0 or _utc(scan.start) != start
                or _utc(observed) != maximum or observed < scan.start):
            raise ContractError("Invalid incremental checkpoint chain")
        watermark = max(observed, watermark or scan.floor)
        if _utc(watermark) != saved:
            raise ContractError("Invalid saved watermark")
        commits.append(CommittedUpdate(oid, digest, scan, observed, end))
    return commits


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _bootstrap_floor() -> datetime:
    midnight = _utc_now().replace(hour=0, minute=0, second=0, microsecond=0)
    return midnight - timedelta(weeks=2)


class Checkpoints:
    """One stream per data root. The latest committed generation is the checkpoint."""

    def __init__(self, data_root: Path, floor: datetime | None, lookback_minutes: int = 60):
        if floor is not None:
            _utc(floor)
        if type(lookback_minutes) is not int or lookback_minutes < 0:
            raise ContractError("Invalid lookback")
        # Apply the same runtime root safeguards as immutable Bronze.
        ObservationStore(data_root)
        self.path = data_root / "control" / "nyc311.sqlite"
        self.floor = floor
        self.lookback = lookback_minutes

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        for path in (self.path.parent, self.path):
            if path.is_symlink() or path.is_junction():
                raise ContractError("Redirected checkpoint storage")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=5)) as db, db:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS incremental_commits (
                generation INTEGER PRIMARY KEY,
                observation_id TEXT UNIQUE NOT NULL,
                manifest_sha256 TEXT NOT NULL,
                floor TEXT NOT NULL,
                start_utc TEXT NOT NULL,
                lookback_minutes INTEGER NOT NULL,
                source_max TEXT NOT NULL,
                watermark TEXT NOT NULL
            )""")
            if not _bounded_schema(db):
                db.execute("ALTER TABLE incremental_commits ADD COLUMN end_utc TEXT")
                db.execute("PRAGMA user_version=2")
            yield db

    def _latest(self, db: sqlite3.Connection) -> Scan:
        row = db.execute("""SELECT generation, floor, watermark FROM incremental_commits
                            ORDER BY generation DESC LIMIT 1""").fetchone()
        if not row:
            return Scan(self.floor or _bootstrap_floor(), 0, None, self.lookback)
        if self.floor is not None and row[1] != _utc(self.floor):
            raise ContractError("Checkpoint bootstrap floor changed")
        watermark = datetime.fromisoformat(row[2])
        _utc(watermark)
        floor = datetime.fromisoformat(row[1])
        _utc(floor)
        return Scan(floor, row[0], watermark, self.lookback)

    def plan(self) -> Scan:
        with self._connection() as db:
            return self._latest(db)

    def commit_verified(
        self, scan: Scan, observation_id: UUID, manifest_sha256: str, source_max: datetime,
        *, end: datetime | None = None,
    ) -> None:
        """Caller verifies a complete nonempty incremental publication before this call.

        Empty or interrupted scans never call this method. Retry the original arguments
        after an uncertain SQLite commit. A different publication needs a fresh plan.
        """
        if not isinstance(observation_id, UUID) or not observation_id.int:
            raise ContractError("Invalid observation ID")
        if not re.fullmatch("[0-9a-f]{64}", manifest_sha256):
            raise ContractError("Invalid manifest digest")
        maximum = _utc(source_max)
        cutoff = _utc(end) if end is not None else None
        if end is not None and source_max >= end:
            raise ContractError("Maximum outside scan upper bound")
        if source_max < scan.start:
            raise ContractError("Maximum precedes scan start")
        values = (
            scan.generation + 1, str(observation_id), manifest_sha256, _utc(scan.floor),
            _utc(scan.start), scan.lookback_minutes, maximum,
            _utc(max(source_max, scan.watermark or scan.floor)), cutoff,
        )
        with self._connection() as db:
            previous = db.execute(
                "SELECT * FROM incremental_commits WHERE observation_id = ?",
                (str(observation_id),),
            ).fetchone()
            if previous == values:
                return
            if previous or scan != self._latest(db):
                raise ContractError("Conflicting publication or stale checkpoint")
            db.execute("INSERT INTO incremental_commits VALUES (?,?,?,?,?,?,?,?,?)", values)
