"""File-level provenance for a single ordered NYC 311 source observation."""

import json
from datetime import date, datetime, timedelta
from hashlib import sha256
from typing import Any

import pyarrow as pa

from .bronze import SOURCE_FIELDS, VERSION, Lineage
from .nyc311 import DATASET_ID, ContractError

OBSERVATION_KEY = b"urbanpulse.observation"
DIGEST_VERSION = "1"


def payload_sha256(table: pa.Table) -> str:
    """Match Phase 2B json.dumps(rows, sort_keys=True) with bounded Python batches."""
    digest = sha256(b"[")
    separator = b""
    for batch in table.select(SOURCE_FIELDS).to_batches(max_chunksize=1000):
        for row in batch.to_pylist():
            digest.update(separator)
            digest.update(json.dumps(row, sort_keys=True, ensure_ascii=True).encode("utf-8"))
            separator = b", "
    digest.update(b"]")
    return digest.hexdigest()


def observation(table: pa.Table, lineage: Lineage, publication: int) -> dict[str, Any]:
    if type(publication) is not int or publication <= 0:
        raise ContractError("Invalid source publication marker")
    return {
        "source_dataset_id": DATASET_ID,
        "partition_key": lineage.start.isoformat(),
        "source_publication_marker": publication,
        "payload_sha256": payload_sha256(table),
        "digest_version": DIGEST_VERSION,
        "contract_version": VERSION,
        "row_count": table.num_rows,
        "dagster_run_id": lineage.run_id,
        "ingested_at_utc": lineage.ingested_at.isoformat(),
        "source_window_start": lineage.start.isoformat(),
        "source_window_end": lineage.end.isoformat(),
        "is_empty": table.num_rows == 0,
    }


def encode_observation(values: dict[str, Any]) -> bytes:
    return json.dumps(values, sort_keys=True, separators=(",", ":")).encode("utf-8")


def verify_observation(
    table: pa.Table, day: date, *, expected: dict[str, Any] | None = None,
) -> None:
    """Verify after schema and row checks. Legacy nonempty files lack this metadata."""
    raw = (table.schema.metadata or {}).get(OBSERVATION_KEY)
    if raw is None:
        if expected is not None or not table.num_rows:
            raise ContractError("Missing Bronze observation metadata")
        return
    try:
        stored = json.loads(raw)
        if table.num_rows:
            run_id = table["_dagster_run_id"][0].as_py()
            ingested = table["_ingested_at_utc"][0].as_py()
        else:
            run_id = stored["dagster_run_id"]
            ingested = datetime.fromisoformat(stored["ingested_at_utc"])
        if not isinstance(run_id, str):
            raise ValueError
        lineage = Lineage(day, day + timedelta(days=1), ingested, run_id)
        actual = observation(table, lineage, stored["source_publication_marker"])
    except (ValueError, TypeError, KeyError) as exc:
        raise ContractError("Invalid Bronze observation metadata") from exc
    if raw != encode_observation(actual) or (expected is not None and actual != expected):
        raise ContractError("Bronze observation or payload digest mismatch")
