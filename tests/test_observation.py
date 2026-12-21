"""Offline checks for the versioned Bronze observation contract."""

import json
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256

import pyarrow as pa
import pytest

from urbanpulse_311.contracts.bronze import SCHEMA, SOURCE_FIELDS, Lineage, build_page
from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.contracts.observation import (
    OBSERVATION_KEY, encode_observation, observation, payload_sha256, verify_observation,
)

DAY = date(2024, 12, 11)
RUN = Lineage(DAY, DAY + timedelta(days=1), datetime(2024, 12, 13, tzinfo=UTC), "first")
ROWS = [
    {"unique_key": "0001", "created_date": "2024-12-11T01:00:00",
     ":updated_at": "2024-12-12T00:00:00Z", "descriptor": "Caf\u00e9"},
    {"unique_key": "0002", "created_date": "2024-12-11T02:00:00",
     ":updated_at": "2024-12-12T00:00:00Z", "descriptor": None},
]


def test_matches_phase_2b_regardless_of_batches_and_lineage() -> None:
    table = pa.Table.from_batches([build_page([row], RUN).batch for row in ROWS])
    expected = sha256(json.dumps(table.select(SOURCE_FIELDS).to_pylist(), sort_keys=True).encode())
    assert payload_sha256(table) == expected.hexdigest()
    rerun = replace(RUN, run_id="second", ingested_at=RUN.ingested_at + timedelta(hours=1))
    other = pa.Table.from_batches([build_page(ROWS, rerun).batch])
    assert not table.equals(other)
    assert payload_sha256(other) == payload_sha256(table)
    assert observation(other, rerun, 2)["payload_sha256"] == observation(table, RUN, 1)["payload_sha256"]


def test_changes_to_payload() -> None:
    table = pa.Table.from_batches([build_page(ROWS, RUN).batch])
    changed = table.set_column(SCHEMA.get_field_index("descriptor"), "descriptor", pa.array(["x", None]))
    for different in (changed, table.slice(1), table.take([1, 0]), pa.concat_tables([table, table])):
        assert payload_sha256(different) != payload_sha256(table)


def test_empty_digest_and_required_observation() -> None:
    table = SCHEMA.empty_table()
    assert payload_sha256(table) == sha256(b"[]").hexdigest()
    with pytest.raises(ContractError, match="Missing"):
        verify_observation(table, DAY)


@pytest.mark.parametrize("field, value", [
    ("partition_key", "2024-12-12"), ("row_count", 1), ("digest_version", "other"),
    ("payload_sha256", "wrong"), ("is_empty", True), ("source_publication_marker", 0),
    ("dagster_run_id", "different"),
])
def test_inconsistent_metadata(field: str, value: object) -> None:
    table = pa.Table.from_batches([build_page(ROWS, RUN).batch])
    data = observation(table, RUN, 1) | {field: value}
    with pytest.raises(ContractError):
        verify_observation(table.replace_schema_metadata({
            OBSERVATION_KEY: encode_observation(data),
        }), DAY)
