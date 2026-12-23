"""Transactional Silver consumer for verified NYC 311 Bronze observations."""

import re
from dataclasses import dataclass
from hashlib import sha256
from typing import Literal
from uuid import UUID

import duckdb
import pyarrow as pa

from ..contracts.bronze import BUSINESS_FIELDS, SOURCE_FIELDS
from ..contracts.nyc311 import ContractError, validate_sample
from ..contracts.observation import encode_observation

# Only fixed contract identifiers are interpolated into SQL. Bind all data values.
FIELDS = ", ".join(BUSINESS_FIELDS)
DDL = ", ".join(f"{name} VARCHAR" for name in BUSINESS_FIELDS)
HASH_VERSION = 1


@dataclass(frozen=True)
class Batch:
    observation_id: str
    kind: Literal["daily", "incremental"]
    manifest_sha256: str
    table: pa.Table


class SilverConflict(ContractError):
    """A conflicting observation must be investigated before it can be applied."""

    def __init__(self, oid: str, count: int, *, recorded: bool):
        self.count = count
        self.recorded = recorded
        detail = "see silver_311_conflicts" if recorded else "conflict reporting failed"
        super().__init__(f"Silver version conflict for {count} keys in {oid}: {detail}")


def initialize(db: duckdb.DuckDBPyConnection) -> None:
    db.execute("SET TimeZone='UTC'")
    db.execute("""
        CREATE TABLE IF NOT EXISTS silver_311_conflicts (
            conflict_id VARCHAR PRIMARY KEY, unique_key VARCHAR NOT NULL,
            conflict_type VARCHAR NOT NULL, existing_observation_id VARCHAR NOT NULL,
            incoming_observation_id VARCHAR NOT NULL, incoming_manifest_sha256 VARCHAR NOT NULL,
            existing_updated_at TIMESTAMPTZ NOT NULL, incoming_updated_at TIMESTAMPTZ NOT NULL,
            existing_hash VARCHAR NOT NULL, incoming_hash VARCHAR NOT NULL,
            existing_hash_version INTEGER NOT NULL, incoming_hash_version INTEGER NOT NULL,
            changed_fields VARCHAR[] NOT NULL, first_detected_at TIMESTAMPTZ NOT NULL,
            last_detected_at TIMESTAMPTZ NOT NULL, attempt_count BIGINT NOT NULL,
            dagster_run_id VARCHAR NOT NULL, resolution_status VARCHAR NOT NULL
                CHECK (resolution_status IN ('OPEN', 'RESOLVED'))
        )
    """)
    db.execute(f"""
        CREATE TABLE IF NOT EXISTS silver_311_current (
            {DDL}, PRIMARY KEY (unique_key),
            source_created_at VARCHAR, source_updated_at TIMESTAMPTZ NOT NULL,
            business_hash VARCHAR NOT NULL, hash_version INTEGER NOT NULL,
            last_observation_id VARCHAR NOT NULL, silver_updated_at TIMESTAMPTZ NOT NULL
        )
    """)
    db.execute("""
        CREATE TABLE IF NOT EXISTS silver_processed_observations (
            observation_id VARCHAR PRIMARY KEY, observation_type VARCHAR NOT NULL,
            manifest_sha256 VARCHAR NOT NULL, rows_read BIGINT NOT NULL,
            rows_inserted BIGINT NOT NULL, rows_updated BIGINT NOT NULL,
            rows_refreshed BIGINT NOT NULL, rows_unchanged BIGINT NOT NULL,
            rows_stale BIGINT NOT NULL, processed_at TIMESTAMPTZ NOT NULL,
            dagster_run_id VARCHAR NOT NULL,
            CHECK (rows_read = rows_inserted + rows_updated + rows_refreshed
                               + rows_unchanged + rows_stale)
        )
    """)


def processed(db: duckdb.DuckDBPyConnection, oid: str, kind: str, digest: str) -> bool:
    if kind not in ("daily", "incremental") or not re.fullmatch("[0-9a-f]{64}", digest):
        raise ContractError("Invalid observation identity")
    try:
        if not UUID(oid).int or str(UUID(oid)) != oid:
            raise ValueError
    except ValueError:
        raise ContractError("Invalid observation UUID") from None
    receipt = db.execute("""
        SELECT observation_type, manifest_sha256 FROM silver_processed_observations
        WHERE observation_id = ?
    """, [oid]).fetchone()
    if receipt and receipt != (kind, digest):
        raise ContractError(f"Observation identity conflict: {oid}")
    return receipt is not None


def _stage(table: pa.Table) -> pa.Table:
    if any(table.column_names.count(f) != 1 or table.schema.field(f).type != pa.string()
           for f in SOURCE_FIELDS):
        raise ContractError("Expected the Bronze source projection")
    source = table.select(SOURCE_FIELDS)
    hashes = []
    seen: set[str] = set()
    for chunk in source.to_batches(max_chunksize=1000):
        for row in chunk.to_pylist():
            validate_sample([row])
            if row["unique_key"] in seen:
                raise ContractError("Duplicate key within a single Bronze observation")
            seen.add(row["unique_key"])
            business = {key: row[key] for key in BUSINESS_FIELDS if key != "unique_key"}
            hashes.append(sha256(encode_observation(business)).hexdigest())
    return source.append_column("business_hash", pa.array(hashes, type=pa.string()))


def _conflict_details(db: duckdb.DuckDBPyConnection, batch: Batch) -> pa.Table:
    # Capture the conflicting versions inside the merge snapshot before rollback.
    differences = ", ".join(
        f"CASE WHEN i.{name} IS DISTINCT FROM s.{name} THEN '{name}' END"
        for name in BUSINESS_FIELDS if name != "unique_key"
    )
    return db.execute(f"""
        SELECT i.unique_key,
               CASE WHEN s.hash_version <> ? THEN 'HASH_VERSION_MISMATCH'
                    ELSE 'EQUAL_TIMESTAMP_DIFFERENT_HASH' END AS conflict_type,
               s.last_observation_id AS existing_observation_id,
               ? AS incoming_observation_id, ? AS incoming_manifest_sha256,
               s.source_updated_at AS existing_updated_at, i.source_updated_at AS incoming_updated_at,
               s.business_hash AS existing_hash, i.business_hash AS incoming_hash,
               s.hash_version AS existing_hash_version, ? AS incoming_hash_version,
               list_filter([{differences}], lambda field: field IS NOT NULL) AS changed_fields
        FROM silver_stage i JOIN silver_311_current s USING (unique_key)
        WHERE i.decision = 'conflict'
    """, [HASH_VERSION, batch.observation_id, batch.manifest_sha256, HASH_VERSION]).to_arrow_table()


def _record_conflicts(db: duckdb.DuckDBPyConnection, details: pa.Table, run_id: str) -> None:
    # One autocommitted statement after the failed business transaction has rolled back.
    db.register("conflict_input", details)
    try:
        db.execute("""
            INSERT INTO silver_311_conflicts BY NAME
            SELECT sha256(to_json(c)) AS conflict_id, c.*, now() AS first_detected_at,
                   now() AS last_detected_at, 1 AS attempt_count,
                   ? AS dagster_run_id, 'OPEN' AS resolution_status
            FROM conflict_input c
            ON CONFLICT (conflict_id) DO UPDATE SET
                last_detected_at = excluded.last_detected_at,
                attempt_count = silver_311_conflicts.attempt_count + 1,
                dagster_run_id = excluded.dagster_run_id, resolution_status = 'OPEN'
        """, [run_id])
    finally:
        db.unregister("conflict_input")


def apply_batch(
    db: duckdb.DuckDBPyConnection, batch: Batch, run_id: str,
) -> dict[str, int] | None:
    """One transaction per observation. A receipt exists only after a successful commit."""
    oid = batch.observation_id
    if processed(db, oid, batch.kind, batch.manifest_sha256):
        return None
    db.register("bronze_input", _stage(batch.table))
    try:
        db.execute("BEGIN TRANSACTION")
        try:
            _classify(db)
            totals = dict(db.execute("SELECT decision, count(*) FROM silver_stage GROUP BY decision").fetchall())
            if not totals.get("conflict"):
                counts = _merge(db, batch, run_id, totals)
                db.execute("COMMIT")
                return counts
            details = _conflict_details(db, batch)
        except Exception:
            db.execute("ROLLBACK")
            raise
        db.execute("ROLLBACK")
        try:
            _record_conflicts(db, details, run_id)
        except Exception as exc:
            raise SilverConflict(oid, totals["conflict"], recorded=False) from exc
        raise SilverConflict(oid, totals["conflict"], recorded=True)
    finally:
        db.unregister("bronze_input")


def _classify(db: duckdb.DuckDBPyConnection) -> None:
    db.execute(f"""
        CREATE TEMP TABLE silver_stage AS
        WITH incoming AS (
            SELECT {FIELDS}, ":created_at" AS source_created_at,
                   CAST(":updated_at" AS TIMESTAMPTZ) AS source_updated_at, business_hash
            FROM bronze_input
        )
        SELECT i.*, CASE
            WHEN s.unique_key IS NULL THEN 'inserted'
            WHEN s.hash_version <> ? THEN 'conflict'
            WHEN i.source_updated_at < s.source_updated_at THEN 'stale'
            WHEN i.source_updated_at = s.source_updated_at THEN
                CASE WHEN i.business_hash = s.business_hash THEN 'unchanged' ELSE 'conflict' END
            WHEN i.business_hash = s.business_hash THEN 'refreshed'
            ELSE 'updated' END AS decision
        FROM incoming i LEFT JOIN silver_311_current s USING (unique_key)
    """, [HASH_VERSION])


def _merge(
    db: duckdb.DuckDBPyConnection, batch: Batch, run_id: str, totals: dict[str, int],
) -> dict[str, int]:
    db.execute(f"""
        INSERT OR REPLACE INTO silver_311_current BY NAME
        SELECT {FIELDS}, source_created_at, source_updated_at, business_hash,
               ? AS hash_version, ? AS last_observation_id, now() AS silver_updated_at
        FROM silver_stage WHERE decision IN ('inserted', 'updated', 'refreshed')
    """, [HASH_VERSION, batch.observation_id])
    counts = {name: totals.get(name, 0)
              for name in ("inserted", "updated", "refreshed", "unchanged", "stale")}
    db.execute("""
        INSERT INTO silver_processed_observations
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, now(), ?)
    """, [batch.observation_id, batch.kind, batch.manifest_sha256, batch.table.num_rows,
          *counts.values(), run_id])
    db.execute("""
        UPDATE silver_311_conflicts SET resolution_status = 'RESOLVED'
        WHERE incoming_observation_id = ? AND incoming_manifest_sha256 = ?
          AND resolution_status = 'OPEN'
    """, [batch.observation_id, batch.manifest_sha256])
    db.execute("DROP TABLE silver_stage")
    return {"rows_read": batch.table.num_rows, **counts}
