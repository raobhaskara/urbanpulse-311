"""Materialize one validated day of NYC 311 requests."""

from dataclasses import asdict
from datetime import UTC, datetime, timedelta

import dagster as dg

from ..contracts.bronze import VERSION, Lineage
from ..contracts.nyc311 import DATASET_ID, ContractError
from ..extraction.nyc311 import Extraction, extract_day
from ..io_managers.parquet import BronzeParquetIOManager
from ..partitions import nyc311_daily_partitions
from ..resources.socrata import NYC_API_POOL, SocrataError, SocrataResource
from ..storage.observations import Snapshot
from .source_profile import nyc311_source_profile


class BronzeConfig(dg.Config):
    page_size: int = 1000
    recovery_operation_id: str | None = None
    empty_approved_for: str | None = None


@dg.asset(
    group_name="bronze",
    partitions_def=nyc311_daily_partitions,
    backfill_policy=dg.BackfillPolicy.multi_run(max_partitions_per_run=1),
    pool=NYC_API_POOL,
    deps=[nyc311_source_profile],
    io_manager_key="bronze_parquet",
    dagster_type=dg.DagsterType(
        name="BronzePublication",
        type_check_fn=lambda _, value: isinstance(value, (Extraction, Snapshot)),
    ),
    retry_policy=dg.RetryPolicy(max_retries=0),
)
def nyc311_bronze_requests(
    context: dg.AssetExecutionContext, config: BronzeConfig, socrata: SocrataResource
) -> dg.Output[Extraction | Snapshot]:
    """Publish the selected NYC creation day using its local calendar boundaries."""
    if not (context.has_partition_key or context.has_partition_key_range):
        raise dg.Failure("Select a daily Bronze partition.", allow_retries=False)
    selection = context.partition_key_range
    if selection.start != selection.end:
        raise dg.Failure("Select exactly one daily Bronze partition.", allow_retries=False)
    key = context.partition_key
    window = context.partition_time_window
    start, end = window.start.date(), window.end.date()
    if start.isoformat() != key or end != start + timedelta(days=1):
        raise dg.Failure("Partition key and daily window disagree.", allow_retries=False)
    if not 1 <= config.page_size <= 1000:
        raise dg.Failure("Use a page size of 1 to 1000.", allow_retries=False)
    if config.empty_approved_for is not None and config.empty_approved_for != key:
        raise dg.Failure("Empty-day approval must match the selected partition.", allow_retries=False)
    run_id = context.run.run_id

    manager: BronzeParquetIOManager = context.resources.bronze_parquet
    try:
        recovered = manager.reserve_for_run(start, run_id, config.recovery_operation_id)
    except ContractError as exc:
        raise dg.Failure(str(exc), allow_retries=False) from None
    common = {
        "dataset_id": DATASET_ID,
        "partition_key": key,
        "contract_version": VERSION,
        "source_window_start": key,
        "source_window_end_exclusive": end.isoformat(),
    }
    if recovered is not None:
        context.log.info("Recovered verified Bronze observation for %s", key)
        return dg.Output(recovered, metadata={
            **common,
            "source_publication": dg.MetadataValue.timestamp(
                float(recovered.manifest["observation"]["source_publication_marker"])
            ),
            "expected_rows": recovered.table.num_rows,
            "dagster/row_count": recovered.table.num_rows,
            "page_count": 0, "extraction_seconds": 0.0,
            "http_attempts": 0, "http_retries": 0, "retry_wait_seconds": 0.0,
        })
    lineage = Lineage(start, end, datetime.now(UTC), run_id)
    context.log.info("Extracting %s from %s inclusive to %s exclusive", DATASET_ID, start, end)
    try:
        result = extract_day(
            socrata, lineage, page_size=config.page_size,
            empty_approved_for=start if config.empty_approved_for is not None else None,
        )
    except (ContractError, SocrataError) as exc:
        raise dg.Failure(str(exc), allow_retries=False) from None

    drift = asdict(result.schema_report)
    fingerprint = drift.pop("fingerprint")
    return dg.Output(result, metadata={
        **common,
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
