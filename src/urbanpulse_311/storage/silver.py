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


def initialize(db: duckdb.DuckDBPyConnection) -> None:
    db.execute("SET TimeZone='UTC'")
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
            counts = _merge(db, batch, run_id)
            db.execute("COMMIT")
            return counts
        except Exception:
            db.execute("ROLLBACK")
            raise
    finally:
        db.unregister("bronze_input")


def _merge(db: duckdb.DuckDBPyConnection, batch: Batch, run_id: str) -> dict[str, int]:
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
    totals = dict(db.execute("SELECT decision, count(*) FROM silver_stage GROUP BY decision").fetchall())
    if totals.get("conflict"):
        raise ContractError(
            f"Silver version conflict for {totals['conflict']} keys in {batch.observation_id}"
        )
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
    db.execute("DROP TABLE silver_stage")
    return {"rows_read": batch.table.num_rows, **counts}
