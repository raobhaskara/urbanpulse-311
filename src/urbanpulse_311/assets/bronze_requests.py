"""Materialize one validated day of NYC 311 requests."""

from dataclasses import asdict
from datetime import UTC, date, datetime, timedelta

import dagster as dg

from ..contracts.bronze import VERSION, Lineage
from ..contracts.nyc311 import DATASET_ID, ContractError
from ..extraction.nyc311 import Extraction, extract_day
from ..io_managers.parquet import BronzeParquetIOManager
from ..resources.socrata import SocrataError, SocrataResource
from .source_profile import nyc311_source_profile


class BronzeConfig(dg.Config):
    source_date: str = "2026-12-11"
    page_size: int = 1000


@dg.asset(
    group_name="bronze",
    deps=[nyc311_source_profile],
    io_manager_key="bronze_parquet",
    retry_policy=dg.RetryPolicy(max_retries=0),
)
def nyc311_bronze_requests(
    context: dg.AssetExecutionContext, config: BronzeConfig, socrata: SocrataResource
) -> dg.Output[Extraction]:
    """Publish one creation day after a successful profile in this run."""
    run_id = context.run.run_id
    events = context.instance.get_records_for_run(
        run_id, of_type=dg.DagsterEventType.ASSET_MATERIALIZATION
    )
    if not any(record.asset_key == nyc311_source_profile.key for record in events.records):
        raise dg.Failure("Select nyc311_source_profile with Bronze in the same run.", allow_retries=False)
    try:
        start = date.fromisoformat(config.source_date)
        end = start + timedelta(days=1)
        if start.isoformat() != config.source_date or not 1 <= config.page_size <= 1000:
            raise ValueError
    except (ValueError, OverflowError):
        raise dg.Failure("Use YYYY-MM-DD and a page size of 1 to 1000.", allow_retries=False) from None

    manager: BronzeParquetIOManager = context.resources.bronze_parquet
    manager.reserve_for_run(start, run_id)
    lineage = Lineage(start, end, datetime.now(UTC), run_id)
    context.log.info("Extracting %s from %s inclusive to %s exclusive", DATASET_ID, start, end)
    try:
        result = extract_day(socrata, lineage, page_size=config.page_size)
    except (ContractError, SocrataError) as exc:
        raise dg.Failure(str(exc), allow_retries=False) from None

    drift = asdict(result.schema_report)
    fingerprint = drift.pop("fingerprint")
    return dg.Output(result, metadata={
        "dataset_id": DATASET_ID,
        "contract_version": VERSION,
        "source_window_start": start.isoformat(),
        "source_window_end_exclusive": end.isoformat(),
        "source_publication": dg.MetadataValue.timestamp(float(result.publication)),
        "schema_fingerprint": fingerprint,
        "schema_drift": dg.MetadataValue.json(drift),
        "expected_rows": result.expected_rows,
        "dagster/row_count": result.table.num_rows,
        "page_size": config.page_size,
        "page_count": result.pages,
        "extraction_seconds": result.duration_seconds,
        "http_attempts": result.attempts,
        "http_retries": result.retries,
        "retry_wait_seconds": result.retry_wait_seconds,
        "closed_before_created": result.closed_before_created,
        "invalid_closed_date": result.invalid_closed_date,
    })
