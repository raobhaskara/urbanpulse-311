"""Strict daily manifests and Parquet metadata. No filesystem or Dagster access."""

import json
import re
from datetime import date, datetime, timedelta
from hashlib import sha256
from typing import Any
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq

from .bronze import SCHEMA, SOURCE_FIELDS, VERSION, Lineage
from .nyc311 import DATASET_ID, ContractError, validate_sample
from .observation import (
    DIGEST_VERSION, OBSERVATION_KEY, encode_observation, verify_observation,
)

PART_KEY = b"urbanpulse.part"
PART_NAME = "part-00000.parquet"
SCHEMA_HASH = sha256(encode_observation({
    "columns": [(f.name, str(f.type), f.nullable) for f in SCHEMA],
})).hexdigest()
PROJECTION_HASH = sha256(encode_observation({"fields": SOURCE_FIELDS})).hexdigest()

# A daily v1 manifest has exactly one part. Multiple parts need a new contract.
_HEADER = {
    "manifest_version": 1, "mode": "daily", "schema_sha256": SCHEMA_HASH,
    "projection_sha256": PROJECTION_HASH,
}
_OBSERVATION_FIELDS = {
    "source_dataset_id", "partition_key", "source_window_start", "source_window_end",
    "source_publication_marker", "row_count", "is_empty", "dagster_run_id",
    "ingested_at_utc", "contract_version", "digest_version", "payload_sha256",
}


def _require(ok: bool, field: str) -> None:
    if not ok:
        raise ContractError(f"Invalid daily manifest: {field}")


def _fields(obj: Any, names: set[str], label: str) -> None:
    _require(type(obj) is dict and obj.keys() == names, label)


def _integer(value: Any, field: str, minimum: int = 0) -> None:
    _require(type(value) is int and value >= minimum, field)


def _hash(value: Any, field: str) -> None:
    _require(type(value) is str and bool(re.fullmatch("[0-9a-f]{64}", value)), field)


def _uuid(value: Any) -> None:
    try:
        if type(value) is str and str(UUID(value)) == value and UUID(value).int:
            return
    except ValueError:
        pass
    raise ContractError("Expected canonical nonzero UUID")


def _utc(value: Any) -> datetime:
    if type(value) is str and re.fullmatch(
        r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|\+00:00)", value
    ):
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            pass
    raise ContractError("Expected UTC timestamp")


def _validate_observation(obs: Any) -> date:
    _fields(obs, _OBSERVATION_FIELDS, "observation fields")
    _require(obs["source_dataset_id"] == DATASET_ID, "dataset")
    _require(obs["contract_version"] == VERSION and obs["digest_version"] == DIGEST_VERSION,
             "source versions")
    _uuid(obs["dagster_run_id"])
    _utc(obs["ingested_at_utc"])
    try:
        day = date.fromisoformat(obs["partition_key"])
        end = day + timedelta(days=1)
    except (TypeError, ValueError, OverflowError):
        raise ContractError("Invalid partition date") from None
    _require(day.isoformat() == obs["partition_key"] == obs["source_window_start"]
             and end.isoformat() == obs["source_window_end"], "daily window")
    _integer(obs["source_publication_marker"], "publication marker", 1)
    _integer(obs["row_count"], "row count")
    _require(obs["is_empty"] is (obs["row_count"] == 0), "empty flag")
    _hash(obs["payload_sha256"], "payload digest")
    if obs["is_empty"]:
        _require(obs["payload_sha256"] == sha256(b"[]").hexdigest(), "empty digest")
    return day


def part_metadata(observation: dict[str, Any], observation_id: str) -> dict[bytes, bytes]:
    """Build the two required footers before the file size and byte hash exist."""
    _validate_observation(observation)
    _uuid(observation_id)
    part = {**_HEADER, "observation_id": observation_id, "ordinal": 0, **observation}
    return {OBSERVATION_KEY: encode_observation(observation), PART_KEY: encode_observation(part)}


def _provenance(data: Any, obs: dict[str, Any]) -> None:
    _require(type(data) is dict, "provenance")
    if data.get("origin") == "live":
        _fields(data, {"origin", "marker_before", "marker_after", "query_sha256",
                       "page_count"}, "live provenance")
        for name in ("marker_before", "marker_after"):
            _integer(data[name], name, 1)
            _require(data[name] == obs["source_publication_marker"], name)
        _hash(data["query_sha256"], "query fingerprint")
        _integer(data["page_count"], "page count")
        _require((data["page_count"] == 0) == obs["is_empty"]
                 and data["page_count"] <= obs["row_count"], "nonempty page count")
        return

    _fields(data, {"origin", "root", "original_path", "original_sha256", "marker_source",
                   "missing_history_reason"}, "import provenance")
    _require(data["origin"] == "import" and data["root"] in ("data", "recovery"), "origin")
    _require(data["marker_source"] in ("embedded", "dagster_event"), "marker source")
    reason = data["missing_history_reason"]
    _require(type(reason) is str and bool(reason.strip()), "missing history reason")
    _hash(data["original_sha256"], "original hash")
    path = data["original_path"]
    _require(type(path) is str and path.endswith(".parquet"), "original path")
    for segment in path.split("/"):
        _require(bool(re.fullmatch(r"[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]+)*", segment))
                 and not re.fullmatch(r"CON|PRN|AUX|NUL|COM\d|LPT\d",
                                      segment.split(".")[0], re.I), "unsafe original path")


def validate_manifest(doc: dict[str, Any]) -> None:
    _fields(doc, set(_HEADER) | {"observation_id", "operation_id", "published_at_utc",
                                 "observation", "provenance", "parts"}, "manifest fields")
    for field, value in _HEADER.items():
        _require(type(doc[field]) is type(value) and doc[field] == value, field)
    _uuid(doc["observation_id"])
    _uuid(doc["operation_id"])
    obs = doc["observation"]
    _validate_observation(obs)
    _require(_utc(doc["published_at_utc"]) >= _utc(obs["ingested_at_utc"]), "publication time")
    _provenance(doc["provenance"], obs)
    parts = doc["parts"]
    _require(type(parts) is list and len(parts) == 1, "one part")
    part = parts[0]
    _fields(part, {"ordinal", "path", "size_bytes", "file_sha256", "row_count"}, "part fields")
    _integer(part["ordinal"], "ordinal")
    _require(part["ordinal"] == 0 and part["path"] == PART_NAME, "part identity")
    _integer(part["size_bytes"], "file length", 1)
    _integer(part["row_count"], "part rows")
    _require(part["row_count"] == obs["row_count"], "total rows")
    _hash(part["file_sha256"], "file digest")


def encode_manifest(doc: dict[str, Any]) -> bytes:
    validate_manifest(doc)
    return encode_observation(doc)


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj = dict(pairs)
    _require(len(obj) == len(pairs), "duplicate JSON key")
    return obj


def decode_manifest(raw: bytes) -> dict[str, Any]:
    _require(type(raw) is bytes, "UTF-8 bytes")
    try:
        doc = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_object)
    except (ValueError, RecursionError):
        raise ContractError("Invalid manifest JSON") from None
    validate_manifest(doc)
    return doc


def verify_part(doc: dict[str, Any], raw: bytes) -> pa.Table:
    """Verify the supplied bytes against the manifest without following any paths."""
    validate_manifest(doc)
    part = doc["parts"][0]
    _require(type(raw) is bytes and len(raw) == part["size_bytes"], "file length")
    _require(sha256(raw).hexdigest() == part["file_sha256"], "file digest")
    try:
        table = pq.ParquetFile(pa.BufferReader(raw)).read()
    except (pa.ArrowException, OSError):
        raise ContractError("Unreadable Parquet part") from None
    obs = doc["observation"]
    _require(table.schema.equals(SCHEMA) and table.num_rows == obs["row_count"], "table")
    metadata = table.schema.metadata or {}
    for key, value in part_metadata(obs, doc["observation_id"]).items():
        _require(metadata.get(key) == value, "part footer")
    day = date.fromisoformat(obs["partition_key"])
    verify_observation(table, day, expected=obs)
    lineage = Lineage(day, day + timedelta(days=1), _utc(obs["ingested_at_utc"]),
                      obs["dagster_run_id"])
    expected = {
        "_source_dataset_id": DATASET_ID, "_contract_version": VERSION,
        "_source_window_start": lineage.start, "_source_window_end": lineage.end,
        "_dagster_run_id": lineage.run_id, "_ingested_at_utc": lineage.ingested_at,
    }
    keys: set[str] = set()
    previous = None
    for batch in table.to_batches(max_chunksize=1000):
        for row in batch.to_pylist():
            _require(all(row[k] == v for k, v in expected.items()), "row lineage")
            validate_sample([row])
            created = datetime.fromisoformat(row["created_date"])
            key = row["unique_key"]
            _require(created.date() == day and key not in keys, "day or key")
            _require(previous is None or previous < (created, key), "cursor order")
            keys.add(key)
            previous = (created, key)
    return table
