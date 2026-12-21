"""One bounded NYC 311 source health profile per materialization."""

from datetime import UTC, datetime

import dagster as dg

from urbanpulse_311.contracts.nyc311 import (
    DATASET_ID,
    PRIMARY_KEY,
    REQUIRED_COLUMNS,
    SAMPLE_FIELDS,
    ContractError,
    validate_metadata,
    validate_sample,
)
from urbanpulse_311.resources.socrata import NYC_API_POOL, SocrataError, SocrataResource


class ProfileConfig(dg.Config):
    """Operational thresholds in hours, independent of NYC's publication policy."""

    warning_hours: int = 36
    stale_hours: int = 48


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dg.asset(
    group_name="source_monitoring", pool=NYC_API_POOL, retry_policy=dg.RetryPolicy(max_retries=0),
)
def nyc311_source_profile(
    context: dg.AssetExecutionContext, config: ProfileConfig, socrata: SocrataResource
) -> dg.MaterializeResult:
    """Check publication health and API compatibility for NYC 311."""
    stage = "metadata"
    context.log.info("Checking Socrata dataset %s", DATASET_ID)
    try:
        metadata = socrata.get_dataset_metadata(DATASET_ID)
        stage = "source contract"
        now = _utc_now()
        profile = validate_metadata(
            metadata,
            now=now,
            warning_hours=config.warning_hours,
            stale_hours=config.stale_hours,
        )
        if profile.freshness == "WARNING":
            context.log.warning("Publication is %.2f hours old", profile.age_hours)

        stage = "data probe"
        sample = socrata.get_sample(DATASET_ID, SAMPLE_FIELDS, limit=1)
        validate_sample(sample)
    except (ContractError, SocrataError) as exc:
        raise dg.Failure(
            description=f"NYC 311 {stage} failed: {exc}",
            metadata={"dataset_id": DATASET_ID, "stage": stage},
            allow_retries=False,
        ) from None

    context.log.info("Source profile passed with %d business columns", profile.column_count)
    return dg.MaterializeResult(
        metadata={
            "dataset_id": dg.MetadataValue.text(DATASET_ID),
            "dataset_name": dg.MetadataValue.text(profile.name),
            "source_url": dg.MetadataValue.url(f"{socrata.base_url.rstrip('/')}/d/{DATASET_ID}"),
            "api_available": dg.MetadataValue.bool(True),
            "primary_key": dg.MetadataValue.text(PRIMARY_KEY),
            "primary_key_config_valid": dg.MetadataValue.bool(True),
            "business_column_count": dg.MetadataValue.int(profile.column_count),
            "required_column_count": dg.MetadataValue.int(len(REQUIRED_COLUMNS)),
            "schema_valid": dg.MetadataValue.bool(True),
            "system_timestamp_available": dg.MetadataValue.bool(True),
            "publication_timestamp": dg.MetadataValue.timestamp(profile.published_at),
            "publication_age_hours": dg.MetadataValue.float(profile.age_hours),
            "freshness_status": dg.MetadataValue.text(profile.freshness),
            "sample_size": dg.MetadataValue.int(len(sample)),
            "profiled_at": dg.MetadataValue.timestamp(now),
        }
    )
