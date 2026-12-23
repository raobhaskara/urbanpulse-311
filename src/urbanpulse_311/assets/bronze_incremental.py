"""Manual, unpartitioned NYC 311 change capture."""

import os
from datetime import datetime

import dagster as dg

from ..io_managers.parquet import BronzeParquetIOManager
from ..resources.socrata import NYC_API_POOL
from ..storage.incremental import publish_updates
from .source_profile import nyc311_source_profile


class IncrementalConfig(dg.Config):
    floor_utc: str | None = None
    lookback_minutes: int = 60
    page_size: int = 1000
    deadline_seconds: float = 600
    allow_publication_skip: bool = False
    force_refresh: bool = False


@dg.asset(
    group_name="bronze",
    deps=[nyc311_source_profile],
    required_resource_keys={"socrata", "bronze_parquet"},
    pool=NYC_API_POOL,
    retry_policy=dg.RetryPolicy(max_retries=0),
    kinds={"parquet"},
)
def nyc311_bronze_incremental(
    context: dg.AssetExecutionContext, config: IncrementalConfig,
) -> dg.MaterializeResult:
    """Scan from the persisted source maximum less overlap, or recover pending publication."""
    floor = config.floor_utc or os.getenv("NYC311_INCREMENTAL_FLOOR_UTC")
    manager: BronzeParquetIOManager = context.resources.bronze_parquet
    result = publish_updates(
        manager.observation_store(), context.resources.socrata, context.run.run_id,
        datetime.fromisoformat(floor) if floor else None, lookback_minutes=config.lookback_minutes,
        page_size=config.page_size, deadline_seconds=config.deadline_seconds,
        allow_publication_skip=config.allow_publication_skip, force_refresh=config.force_refresh,
    )
    if result["recovered"]:
        status = "recovered"
    elif result.get("skipped"):
        status = "skipped"
        context.log.info("Publication %s already processed. Skipping data pages.", result["publication"])
    else:
        status = "published" if result["rows"] else "empty"
    return dg.MaterializeResult(metadata={
        "dagster/row_count": result["rows"],
        "status": status,
        "schema_report": dg.MetadataValue.json(result["schema_report"]),
        **{key: value for key, value in result.items() if key not in {"schema_report", "rows"}},
    })
