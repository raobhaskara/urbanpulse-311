import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from urbanpulse_311.contracts.bronze import (
    BUSINESS_FIELDS, SCHEMA, SOURCE_FIELDS, Lineage, build_page, inspect_schema,
)
from urbanpulse_311.contracts.nyc311 import ContractError, REQUIRED_COLUMNS

WINDOW = Lineage(date(2026, 12, 11), date(2026, 12, 12), datetime(2026, 12, 13, tzinfo=UTC), "run1")
PAGES = json.loads((Path(__file__).parent / "fixtures/bronze_pages.json").read_text())


def test_projection_and_lineage() -> None:
    page = build_page(PAGES[0], WINDOW)
    assert page.batch.schema == SCHEMA
    assert len(SOURCE_FIELDS) == 18 and len(SCHEMA) == 24
    assert all(SCHEMA.field(k).type == pa.string() for k in SOURCE_FIELDS)
    assert {k for k in SOURCE_FIELDS if not SCHEMA.field(k).nullable} == {
        "unique_key", "created_date", ":updated_at",
    }
    first, second = page.batch.to_pylist()
    assert first["unique_key"] == "0007" and first["incident_zip"] == "00123"
    assert first["status"] is None and first["agency"] is None
    assert "incident_address" not in first
    for name in ("created_date", ":updated_at"):
        assert first[name] == PAGES[0][0][name]
    assert first["_source_dataset_id"] == "erm2-nwe9"
    assert first["_contract_version"] == "1"
    assert first["_ingested_at_utc"] == WINDOW.ingested_at
    assert first["_dagster_run_id"] == WINDOW.run_id
    assert first["_source_window_start"] == WINDOW.start
    assert first["_source_window_end"] == WINDOW.end
    assert page.closed_before_created == 1
    assert second["closed_date"] == PAGES[0][1]["closed_date"]
    last = build_page(PAGES[1], WINDOW)
    assert last.invalid_closed_date == 1
    assert last.batch.to_pylist()[0]["closed_date"] == "invalid"


@pytest.mark.parametrize("change", [
    {"unique_key": " "}, {"unique_key": 7}, {"incident_zip": 123},
    {"created_date": "2026-12-10T23:59:59"}, {"created_date": "2026-12-12T00:00:00"},
    {"created_date": "2026-12-11T12:00:00Z"}, {":updated_at": None},
    {":updated_at": "2026-12-12T00:00:00"}, {":updated_at": "bad"},
])
def test_bad_record(change: dict[str, Any]) -> None:
    with pytest.raises(ContractError):
        build_page([PAGES[0][0] | change], WINDOW)


def test_invalid_inputs() -> None:
    with pytest.raises(ContractError):
        build_page([], WINDOW)
    with pytest.raises(ContractError):
        Lineage(WINDOW.start, WINDOW.start, WINDOW.ingested_at, "run")
    with pytest.raises(ContractError):
        Lineage(WINDOW.start, WINDOW.end, datetime(2026, 12, 13), "run")
    with pytest.raises(ContractError):
        Lineage(WINDOW.start, WINDOW.end, WINDOW.ingested_at, " ")


def test_live_display_labels() -> None:
    columns = [
        {"fieldName": "complaint_type", "dataTypeName": "text",
         "name": "Problem (formerly Complaint Type)"},
        {"fieldName": "descriptor", "dataTypeName": "text",
         "name": "Problem Detail (formerly Descriptor)"},
    ]
    report = inspect_schema(columns)
    assert not report.label_changes
    columns[0]["name"] = "Another label"
    renamed = inspect_schema(columns)
    assert renamed.label_changes == ("complaint_type",)
    assert renamed.fingerprint == report.fingerprint


def test_drift() -> None:
    columns = [
        {"fieldName": name, "dataTypeName": REQUIRED_COLUMNS.get(name, "calendar_date"
         if name == "due_date" else "text")}
        for name in BUSINESS_FIELDS
    ]
    baseline = inspect_schema(columns)
    baseline.require_compatible()
    assert len(baseline.removed) == 28 and not baseline.added
    assert inspect_schema(columns[::-1]) == baseline
    columns.append({"fieldName": ":@computed_region_x", "dataTypeName": "number"})
    assert inspect_schema(columns) == baseline
    columns.append({"fieldName": "new_field", "dataTypeName": "text"})
    next(c for c in columns if c["fieldName"] == "descriptor")["name"] = "Renamed"
    drift = inspect_schema(columns)
    drift.require_compatible()
    assert drift.added == ("new_field",) and drift.label_changes == ("descriptor",)
    assert drift.fingerprint != baseline.fingerprint
    columns[0]["dataTypeName"] = "number"
    assert inspect_schema(columns).type_changes == ("unique_key",)
    with pytest.raises(ContractError, match="unique_key"):
        inspect_schema(columns).require_compatible()
    with pytest.raises(ContractError, match="unique_key"):
        inspect_schema(columns[1:]).require_compatible()
    with pytest.raises(ContractError):
        inspect_schema(columns + columns)
