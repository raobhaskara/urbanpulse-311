"""In-memory Phase 4.2.1 checks. Never open the runtime archive."""

from datetime import UTC, date, datetime
from hashlib import sha256
from typing import Any
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from urbanpulse_311.contracts.bronze import SCHEMA, Lineage, build_page
from urbanpulse_311.contracts.manifest import (
    PART_KEY, PART_NAME, PROJECTION_HASH, SCHEMA_HASH, decode_manifest,
    encode_manifest, part_metadata, verify_part,
)
from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.contracts.observation import OBSERVATION_KEY, observation

RUN = Lineage(date(2024, 12, 11), date(2024, 12, 12),
              datetime(2024, 12, 13, tzinfo=UTC), str(UUID(int=1)))
OBS_ID = str(UUID(int=2))
ROWS = [
    {"unique_key": key, "created_date": "2024-12-11T01:00:00",
     ":updated_at": "2024-12-12T01:00:00Z"} for key in ("001", "002")
]
IMPORT = {
    "origin": "import", "root": "recovery",
    "original_path": "phase3.7/20261221T024805Z/nyc311_2024-12-11.parquet",
    "original_sha256": "a" * 64, "marker_source": "dagster_event",
    "missing_history_reason": "Original run did not record query or page count.",
}


def pack(doc: dict[str, Any], table: pa.Table) -> bytes:
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink)
    raw = sink.getvalue().to_pybytes()
    doc["parts"] = [{"ordinal": 0, "path": PART_NAME, "row_count": table.num_rows,
                     "size_bytes": len(raw), "file_sha256": sha256(raw).hexdigest()}]
    return raw


def sample(table: pa.Table | None = None) -> tuple[dict[str, Any], bytes]:
    if table is None:
        table = pa.Table.from_batches([build_page(ROWS, RUN).batch])
    obs = observation(table, RUN, 12)
    doc = {
        "manifest_version": 1, "mode": "daily", "schema_sha256": SCHEMA_HASH,
        "projection_sha256": PROJECTION_HASH, "observation_id": OBS_ID,
        "operation_id": str(UUID(int=3)), "published_at_utc": "2024-12-14T00:00:00Z",
        "observation": obs,
        "provenance": {"origin": "live", "query_sha256": "b" * 64, "marker_before": 12,
                       "marker_after": 12, "page_count": int(bool(table.num_rows))},
    }
    return doc, pack(doc, table.replace_schema_metadata(part_metadata(obs, OBS_ID)))


@pytest.mark.parametrize("origin", ["live", "embedded", "dagster_event"])
def test_round_trip(origin: str) -> None:
    doc, raw = sample()
    if origin != "live":
        doc["provenance"] = IMPORT | {"marker_source": origin}
    encoded = encode_manifest(doc)
    assert decode_manifest(encoded) == doc
    assert encode_manifest(dict(reversed(doc.items()))) == encoded
    assert verify_part(doc, raw)["unique_key"].to_pylist() == ["001", "002"]


def test_arrow_rejects_null_required_timestamp() -> None:
    rows = build_page(ROWS, RUN).batch.to_pylist()
    rows[1][":updated_at"] = None
    with pytest.raises(pa.ArrowInvalid, match="non-nullable"):
        sample(pa.Table.from_pylist(rows, schema=SCHEMA))


def test_unreadable_file_even_with_matching_hash() -> None:
    doc, _ = sample()
    raw = b"not parquet"
    doc["parts"][0].update(size_bytes=len(raw), file_sha256=sha256(raw).hexdigest())
    with pytest.raises(ContractError, match="Unreadable"):
        verify_part(doc, raw)


def test_empty_requires_both_footers() -> None:
    doc, raw = sample(SCHEMA.empty_table())
    assert verify_part(doc, raw).num_rows == 0
    raw = pack(doc, SCHEMA.empty_table())
    with pytest.raises(ContractError):
        verify_part(doc, raw)


@pytest.mark.parametrize("path,bad", [
    ("manifest_version", True), ("manifest_version", 2), ("mode", "incremental"),
    ("observation_id", "invalid"), ("operation_id", str(UUID(int=0))),
    ("published_at_utc", "2024-12-10T00:00:00Z"), ("schema_sha256", "a" * 64),
    ("projection_sha256", None), ("observation.source_dataset_id", "wrong"),
    ("observation.partition_key", "20241211"), ("observation.source_window_end", "2024-12-13"),
    ("observation.ingested_at_utc", "2024-12-13T00:00:00"),
    ("observation.row_count", -1), ("observation.is_empty", 0),
    ("observation.payload_sha256", "short"), ("observation.digest_version", "2"),
    ("observation.contract_version", 1), ("observation.dagster_run_id", ""),
    ("provenance.marker_before", 11), ("provenance.marker_after", 12.0),
    ("provenance.page_count", 0), ("provenance.origin", "import"),
    ("part.ordinal", False), ("part.row_count", 1), ("part.size_bytes", 0),
    ("part.path", "../part-00000.parquet"), ("part.file_sha256", "x" * 64),
    ("parts", []), ("parts", [{}, {}]), ("unknown", 1),
])
def test_strict_fields(path: str, bad: object) -> None:
    doc, _ = sample()
    parent, _, key = path.rpartition(".")
    target = doc["parts"][0] if parent == "part" else doc[parent] if parent else doc
    target[key] = bad
    with pytest.raises(ContractError):
        encode_manifest(doc)


@pytest.mark.parametrize("bad", [
    "../x.parquet", "/x.parquet", "a//x.parquet", "C:/x.parquet",
    "a\\x.parquet", "CON.parquet", "a:stream.parquet", "a/./x.parquet",
])
def test_import_path(bad: str) -> None:
    doc, _ = sample()
    doc["provenance"] = IMPORT | {"original_path": bad}
    with pytest.raises(ContractError):
        encode_manifest(doc)


def test_import_evidence_required() -> None:
    doc, _ = sample()
    for field in IMPORT:
        doc["provenance"] = {k: v for k, v in IMPORT.items() if k != field}
        with pytest.raises(ContractError):
            encode_manifest(doc)


def test_duplicate_json_field() -> None:
    raw = encode_manifest(sample()[0])
    with pytest.raises(ContractError):
        decode_manifest(raw.replace(b'"ordinal":0', b'"ordinal":1,"ordinal":0'))


@pytest.mark.parametrize("bad", [b"\xff", b"null", b"{", b"[]", b"{}"])
def test_invalid_json(bad: bytes) -> None:
    with pytest.raises(ContractError):
        decode_manifest(bad)


@pytest.mark.parametrize("key", [PART_KEY, OBSERVATION_KEY])
def test_stripped_footer_with_recomputed_file_digest(key: bytes) -> None:
    doc, raw = sample()
    table = verify_part(doc, raw)
    metadata = dict(table.schema.metadata or {})
    del metadata[key]
    raw = pack(doc, table.replace_schema_metadata(metadata))
    with pytest.raises(ContractError, match="footer"):
        verify_part(doc, raw)


def test_corrupt_file_or_swapped_manifest() -> None:
    doc, raw = sample()
    for bad in (raw[:-1], raw[:-1] + b"!", b"invalid"):
        with pytest.raises(ContractError):
            verify_part(doc, bad)
    doc["observation_id"] = str(UUID(int=9))
    with pytest.raises(ContractError, match="footer"):
        verify_part(doc, raw)


def test_changed_payload_even_with_fresh_file_hash() -> None:
    doc, raw = sample()
    table = verify_part(doc, raw)
    altered = table.set_column(SCHEMA.get_field_index("status"), SCHEMA.field("status"),
                               pa.array(["Closed", None]))
    raw = pack(doc, altered)
    with pytest.raises(ContractError, match="digest"):
        verify_part(doc, raw)


@pytest.mark.parametrize("change", [
    {"unique_key": "001"}, {"unique_key": "000"}, {"created_date": "2024-12-12T00:00:00"},
    {"_dagster_run_id": str(UUID(int=4))}, {"_contract_version": "different"},
    {":updated_at": "invalid"}, {"_source_window_start": date(2024, 12, 10)},
])
def test_invalid_rows_with_matching_digests(change: dict[str, object]) -> None:
    rows = build_page(ROWS, RUN).batch.to_pylist()
    rows[1].update(change)
    doc, raw = sample(pa.Table.from_pylist(rows, schema=SCHEMA))
    with pytest.raises(ContractError):
        verify_part(doc, raw)
