"""Versioned NYC 311 Bronze projection and offline page validation."""

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa

from .nyc311 import DATASET_ID, PRIMARY_KEY, SAMPLE_FIELDS, ContractError, validate_sample

_BASELINE = json.loads(Path(__file__).with_name("nyc311_schema.json").read_text("utf-8"))
VERSION: str = _BASELINE["version"]
BUSINESS_FIELDS = (
    PRIMARY_KEY, "created_date", "closed_date", "agency", "agency_name",
    "complaint_type", "descriptor", "location_type", "incident_zip", "city",
    "borough", "status", "due_date", "resolution_action_updated_date",
    "open_data_channel_type", "community_board",
)
SOURCE_FIELDS = BUSINESS_FIELDS + (":created_at", ":updated_at")
SCHEMA = pa.schema([
    *(pa.field(name, pa.string(), nullable=name not in SAMPLE_FIELDS)
      for name in SOURCE_FIELDS),
    pa.field("_source_dataset_id", pa.string(), nullable=False),
    pa.field("_ingested_at_utc", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("_dagster_run_id", pa.string(), nullable=False),
    pa.field("_source_window_start", pa.date32(), nullable=False),
    pa.field("_source_window_end", pa.date32(), nullable=False),
    pa.field("_contract_version", pa.string(), nullable=False),
])


@dataclass(frozen=True)
class SchemaReport:
    fingerprint: str
    added: tuple[str, ...]
    removed: tuple[str, ...]
    type_changes: tuple[str, ...]
    label_changes: tuple[str, ...]

    def require_compatible(self) -> None:
        affected = set(BUSINESS_FIELDS).intersection(self.removed + self.type_changes)
        if affected:
            raise ContractError("Incompatible Bronze fields: " + ", ".join(sorted(affected)))


def inspect_schema(columns: Sequence[Mapping[str, Any]]) -> SchemaReport:
    """Compare published business fields independently of their display order."""
    expected = _BASELINE["fields"]
    labels = _BASELINE["labels"]
    actual: dict[str, str] = {}
    renamed = []
    for column in columns:
        name = column.get("fieldName")
        if not isinstance(name, str) or not name.strip() or name in actual:
            raise ContractError("Missing or duplicate metadata field")
        if name.startswith(":"):
            continue
        kind = column.get("dataTypeName")
        if not isinstance(kind, str) or not kind.strip():
            raise ContractError("Missing metadata type")
        actual[name] = kind
        if name in labels and column.get("name", labels[name]) != labels[name]:
            renamed.append(name)
    digest = sha256(json.dumps(actual, sort_keys=True).encode()).hexdigest()
    return SchemaReport(
        digest,
        tuple(sorted(actual.keys() - expected.keys())),
        tuple(sorted(expected.keys() - actual.keys())),
        tuple(sorted(k for k in actual.keys() & expected.keys() if actual[k] != expected[k])),
        tuple(sorted(renamed)),
    )


@dataclass(frozen=True)
class Lineage:
    start: date
    end: date
    ingested_at: datetime
    run_id: str

    def __post_init__(self) -> None:
        if type(self.start) is not date or type(self.end) is not date or self.start >= self.end:
            raise ContractError("Expected increasing window dates")
        if self.ingested_at.utcoffset() != timedelta(0) or not self.run_id.strip():
            raise ContractError("Expected UTC ingestion time and run ID")


@dataclass(frozen=True)
class BronzePage:
    batch: pa.RecordBatch
    closed_before_created: int
    invalid_closed_date: int


def build_page(rows: Sequence[dict[str, Any]], lineage: Lineage) -> BronzePage:
    """Validate one page. Cross-page ordering and completeness belong to extraction."""
    if not rows:
        raise ContractError("Expected a nonempty Bronze page")
    early = invalid = 0
    projected = []
    for row in rows:
        validate_sample([row])
        created = datetime.fromisoformat(row["created_date"])
        if not lineage.start <= created.date() < lineage.end:
            raise ContractError("created_date outside source window")
        values = {name: row.get(name) for name in SOURCE_FIELDS}
        if any(v is not None and not isinstance(v, str) for v in values.values()):
            raise ContractError("Expected text or null in Bronze projection")
        closed = values["closed_date"]
        if closed is not None:
            try:
                parsed = datetime.fromisoformat(closed)
                if "T" not in closed or parsed.tzinfo is not None:
                    raise ValueError
                early += int(parsed < created)
            except ValueError:
                invalid += 1
        projected.append({
            **values,
            "_source_dataset_id": DATASET_ID,
            "_ingested_at_utc": lineage.ingested_at,
            "_dagster_run_id": lineage.run_id,
            "_source_window_start": lineage.start,
            "_source_window_end": lineage.end,
            "_contract_version": VERSION,
        })
    return BronzePage(pa.RecordBatch.from_pylist(projected, schema=SCHEMA), early, invalid)
