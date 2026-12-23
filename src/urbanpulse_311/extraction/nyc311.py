"""Read one historical creation day without writing or materializing data."""

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from hashlib import sha256
from time import monotonic

import pyarrow as pa

from ..contracts.bronze import SCHEMA, SOURCE_FIELDS, Lineage, SchemaReport, build_page, inspect_schema
from ..contracts.nyc311 import DATASET_ID, PRIMARY_KEY, ContractError
from ..contracts.observation import encode_observation
from ..resources.socrata import ReadBudget, SocrataResource

MAX_ROWS = 50_000
MAX_PAGES = 100
MAX_BYTES = 128 * 1024 * 1024


@dataclass(frozen=True)
class Extraction:
    table: pa.Table
    lineage: Lineage
    schema_report: SchemaReport
    publication: int
    expected_rows: int
    pages: int
    duration_seconds: float
    attempts: int
    retries: int
    retry_wait_seconds: float
    closed_before_created: int
    invalid_closed_date: int
    empty_approved_for: date | None = None
    final_count: int | None = None
    final_marker: int | None = None
    query_sha256: str | None = None


def source_snapshot(resource: SocrataResource, budget: ReadBudget) -> tuple[int, SchemaReport]:
    metadata = resource.get_dataset_metadata(DATASET_ID, budget=budget)
    marker = metadata.get("rowsUpdatedAt")
    if metadata.get("id") != DATASET_ID or type(marker) is not int or marker <= 0:
        raise ContractError("Invalid dataset or publication marker")
    columns = metadata["columns"]
    if any(not isinstance(column, dict) for column in columns):
        raise ContractError("Invalid source columns")
    report = inspect_schema(columns)
    if report.added or report.removed or report.type_changes or report.label_changes:
        logging.getLogger(__name__).warning("NYC 311 schema drift %s", report)
    report.require_compatible()
    identifier = metadata.get("rowIdentifierColumnId")
    if identifier is None or [
        col["fieldName"] for col in columns if col.get("id") == identifier
    ] != [PRIMARY_KEY]:
        raise ContractError("Expected unique_key row identifier")
    return marker, report


def extract_day(
    resource: SocrataResource, lineage: Lineage, *, page_size: int = 1000,
    deadline_seconds: float = 300, empty_approved_for: date | None = None,
) -> Extraction:
    """Fail closed on inconsistent pages. Source checks cannot guarantee snapshot isolation."""
    budget = ReadBudget(deadline_seconds)
    start, end = lineage.start, lineage.end
    if end - start != timedelta(days=1):
        raise ValueError("Expected one calendar day")
    if type(page_size) is not int or not 1 <= page_size <= 1000:
        raise ValueError("Expected page size from 1 to 1000")
    if empty_approved_for is not None and empty_approved_for != start:
        raise ContractError("Empty-day approval must match the selected partition")
    publication, report = source_snapshot(resource, budget)
    expected = resource.get_window_count(DATASET_ID, start, end, budget=budget)
    if expected == 0 and empty_approved_for != start:
        raise ContractError("Unexpected zero count without date-specific approval")
    if not 0 <= expected <= min(MAX_ROWS, MAX_PAGES * page_size):
        raise ContractError("Window count outside extraction limits")

    batches: list[pa.RecordBatch] = []
    seen: set[str] = set()
    cursor: tuple[datetime, str] | None = None
    size = early = invalid = 0
    while len(seen) < expected:
        rows = resource.get_page(
            DATASET_ID, start, end, SOURCE_FIELDS, cursor=cursor,
            limit=page_size, page=len(batches) + 1, budget=budget,
        )
        if len(rows) != min(page_size, expected - len(seen)):
            raise ContractError("Incomplete or oversized page relative to window count")
        page = build_page(rows, lineage)
        for row in rows:
            key = row[PRIMARY_KEY]
            current = (datetime.fromisoformat(row["created_date"]), key)
            if key in seen:
                raise ContractError("Duplicate unique_key")
            if cursor is not None and current <= cursor:
                raise ContractError("Non-increasing composite cursor")
            seen.add(key)
            cursor = current
        size += page.batch.nbytes
        if size > MAX_BYTES:
            raise ContractError("Arrow byte limit exceeded")
        batches.append(page.batch)
        early += page.closed_before_created
        invalid += page.invalid_closed_date
        budget.remaining()

    table = pa.Table.from_batches(batches, schema=SCHEMA)
    final_count = resource.get_window_count(DATASET_ID, start, end, budget=budget)
    if table.num_rows != expected or final_count != expected:
        raise ContractError("Window count changed during extraction")
    final_marker, final_report = source_snapshot(resource, budget)
    if final_marker != publication or final_report.fingerprint != report.fingerprint:
        raise ContractError("Publication or schema changed during extraction")
    budget.remaining()
    return Extraction(
        table=table, lineage=lineage, schema_report=report, publication=publication,
        expected_rows=expected, pages=len(batches), duration_seconds=monotonic() - budget.started,
        attempts=budget.attempts, retries=budget.retries, retry_wait_seconds=budget.wait_seconds,
        closed_before_created=early, invalid_closed_date=invalid,
        empty_approved_for=empty_approved_for, final_count=final_count, final_marker=final_marker,
        query_sha256=sha256(encode_observation({
            "dataset": DATASET_ID, "fields": SOURCE_FIELDS, "page_size": page_size,
            "created_gte": start.isoformat(), "created_lt": end.isoformat(),
            "order": ["created_date ASC", "unique_key ASC"],
        })).hexdigest(),
    )
