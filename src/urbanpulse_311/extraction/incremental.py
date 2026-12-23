"""Source-driven NYC 311 scans. Publication and checkpointing belong to the caller."""

import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from time import monotonic

import pyarrow as pa

from ..contracts.bronze import SCHEMA, SOURCE_FIELDS, SchemaReport
from ..contracts.nyc311 import DATASET_ID, PRIMARY_KEY, ContractError, validate_sample
from ..resources.socrata import ReadBudget, SocrataResource
from ..storage.checkpoints import Scan
from .nyc311 import source_snapshot

PROJECTION = pa.schema([SCHEMA.field(name) for name in SOURCE_FIELDS])


@dataclass(frozen=True)
class UpdateScanResult:
    source_max: datetime | None
    publication: int
    schema_report: SchemaReport
    rows: int
    data_pages: int
    arrow_bytes: int
    attempts: int
    retries: int
    retry_wait_seconds: float
    duration_seconds: float
    timestamp_ties: int = 0
    skipped: bool = False


def extract_updates(
    resource: SocrataResource, scan: Scan, stage: Callable[[pa.RecordBatch], None],
    *, end: datetime, page_size: int = 1000, deadline_seconds: float = 300,
    recent_publication: tuple[int, str] | None = None,
    max_pages: int = 1000, max_rows: int = 1_000_000, max_bytes: int = 512 * 1024**2,
) -> UpdateScanResult:
    """Stage validated pages. Discard all staged output if this function raises.

    Page limits exclude the terminal empty response. Keep only the current page
    and a bounded set of keys to reject records moving during pagination.
    """
    if any(type(n) is not int or n < 1 for n in (page_size, max_pages, max_rows, max_bytes)):
        raise ValueError("Expected positive integer extraction limits")
    if page_size > 1000:
        raise ValueError("Expected page size up to 1000")
    budget = ReadBudget(deadline_seconds)
    start = scan.start
    if end.utcoffset() != timedelta(0) or end <= start:
        raise ContractError("Invalid incremental scan window")
    marker, report = source_snapshot(resource, budget)
    if recent_publication == (marker, report.fingerprint):
        budget.remaining()
        return UpdateScanResult(
            None, marker, report, 0, 0, 0, budget.attempts, budget.retries,
            budget.wait_seconds, monotonic() - budget.started, skipped=True,
        )
    cursor: tuple[datetime, str] | None = None
    seen: set[str] = set()
    pages = size = ties = 0
    while True:
        rows = resource.get_update_page(
            DATASET_ID, start, end, SOURCE_FIELDS, cursor=cursor, limit=page_size,
            page=pages + 1, budget=budget,
        )
        if not rows:
            break
        if pages >= max_pages or len(seen) + len(rows) > max_rows:
            raise ContractError("Incremental page or row limit exceeded")
        for row in rows:
            validate_sample([row])
            if any(row.get(k) is not None and not isinstance(row[k], str) for k in SOURCE_FIELDS):
                raise ContractError("Expected text or null in Bronze projection")
            raw = row[":updated_at"]
            # fromisoformat silently truncates fractions beyond microsecond precision.
            if not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|\+00:00)", raw):
                raise ContractError("Unsupported update timestamp precision or format")
            instant, key = datetime.fromisoformat(raw), row[PRIMARY_KEY]
            if not start <= instant < end or (cursor is not None and (instant, key) <= cursor):
                raise ContractError("Update cursor outside scan or failed to advance")
            if key in seen:
                raise ContractError("Repeated unique_key during update scan")
            if cursor is not None and instant == cursor[0]:
                ties += 1
            seen.add(key)
            cursor = instant, key
        batch = pa.RecordBatch.from_pylist(rows, schema=PROJECTION)
        size += batch.nbytes
        if size > max_bytes:
            raise ContractError("Incremental Arrow byte limit exceeded")
        budget.remaining()
        stage(batch)
        budget.remaining()
        pages += 1

    final_marker, final_report = source_snapshot(resource, budget)
    if marker != final_marker or report.fingerprint != final_report.fingerprint:
        raise ContractError("Publication or schema changed during update scan")
    budget.remaining()
    return UpdateScanResult(
        cursor[0] if cursor else None, marker, report, len(seen), pages, size,
        budget.attempts, budget.retries, budget.wait_seconds, monotonic() - budget.started, ties,
    )
