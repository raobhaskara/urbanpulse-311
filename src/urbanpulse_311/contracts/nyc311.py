"""NYC 311 profile rules. No HTTP calls or Dagster state are needed here."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

DATASET_ID = "erm2-nwe9"
PRIMARY_KEY = "unique_key"
SAMPLE_FIELDS = (PRIMARY_KEY, "created_date", ":updated_at")
REQUIRED_COLUMNS = {
    PRIMARY_KEY: "text",
    "created_date": "calendar_date",
    "closed_date": "calendar_date",
    "agency": "text",
    "complaint_type": "text",
    "descriptor": "text",
    "borough": "text",
    "status": "text",
    "resolution_action_updated_date": "calendar_date",
}


class ContractError(ValueError):
    """A source health failure with a message safe for Dagster logs."""


@dataclass(frozen=True)
class SourceProfile:
    name: str
    column_count: int
    published_at: datetime
    age_hours: float
    freshness: str


def validate_metadata(
    metadata: dict[str, Any],
    *,
    now: datetime,
    warning_hours: int = 36,
    stale_hours: int = 48,
) -> SourceProfile:
    """Validate published fields and resolve the row identifier by column ID."""
    if not 0 < warning_hours < stale_hours:
        raise ContractError("Expected 0 < warning_hours < stale_hours")
    if metadata.get("id") != DATASET_ID:
        raise ContractError(f"Expected dataset {DATASET_ID}")
    name = metadata.get("name")
    if not isinstance(name, str) or not name.strip():
        raise ContractError("Missing dataset name")

    fields: dict[str, str] = {}
    identifier = metadata.get("rowIdentifierColumnId")
    key_names = []
    for column in metadata["columns"]:
        if not isinstance(column, dict):
            raise ContractError("Malformed column descriptor")
        field = column.get("fieldName")
        if not isinstance(field, str) or not field or field in fields:
            raise ContractError("Missing or duplicate column name")
        fields[field] = column.get("dataTypeName", "")
        if identifier is not None and column.get("id") == identifier:
            key_names.append(field)

    for field, expected in REQUIRED_COLUMNS.items():
        if field not in fields:
            raise ContractError(f"Missing required column: {field}")
        if fields[field] != expected:
            raise ContractError(f"Expected {field} to have type {expected}")
    if key_names != [PRIMARY_KEY]:
        raise ContractError("Configured row identifier must resolve to unique_key")

    # rowsUpdatedAt is the dataset publication signal, in Unix seconds.
    timestamp = metadata.get("rowsUpdatedAt")
    if type(timestamp) is not int or timestamp <= 0:
        raise ContractError("Missing or invalid rowsUpdatedAt")
    try:
        published_at = datetime.fromtimestamp(timestamp, UTC)
    except (ValueError, OverflowError, OSError) as exc:
        raise ContractError("Invalid rowsUpdatedAt range") from exc

    age = now - published_at
    if age < -timedelta(minutes=5):
        raise ContractError("Publication timestamp is more than five minutes in the future")
    hours = max(0.0, age.total_seconds() / 3600)
    if hours > stale_hours:
        raise ContractError(f"Stale publication: {hours:.2f} hours old (limit {stale_hours}h)")
    freshness = "WARNING" if hours > warning_hours else "HEALTHY"
    count = sum(not field.startswith(":") for field in fields)
    return SourceProfile(name, count, published_at, hours, freshness)


def validate_sample(rows: list[dict[str, Any]]) -> None:
    """Check one projected row without persisting it or exposing values in errors."""
    if len(rows) != 1:
        raise ContractError("Expected one sample row")
    row = rows[0]
    key = row.get(PRIMARY_KEY)
    if not isinstance(key, str) or not key.strip():
        raise ContractError("Sample requires a nonblank text unique_key")

    # Service dates are local wall times. Socrata system fields carry an offset.
    for field in ("created_date", ":updated_at"):
        value = row.get(field)
        if not isinstance(value, str) or "T" not in value:
            raise ContractError(f"Missing or invalid sample timestamp: {field}")
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            raise ContractError(f"Invalid sample timestamp: {field}") from None
        if field == ":updated_at" and parsed.utcoffset() != timedelta(0):
            raise ContractError("Expected UTC offset on :updated_at")
        if field == "created_date" and parsed.tzinfo is not None:
            raise ContractError("Expected offset-free created_date")
