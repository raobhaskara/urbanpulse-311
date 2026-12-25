"""Manual execution plans for the existing NYC 311 assets."""

import dagster as dg

from .assets.bronze_incremental import nyc311_bronze_incremental
from .assets.bronze_requests import nyc311_bronze_requests
from .assets.dbt_analytics import dbt_analytics
from .assets.silver_requests import nyc311_silver_requests_current
from .assets.source_profile import nyc311_source_profile
from .concurrency import WRITER_TAGS

nyc311_source_health_job = dg.define_asset_job(
    "nyc311_source_health_job",
    selection=dg.AssetSelection.assets(nyc311_source_profile),
    description="Check NYC 311 metadata, freshness and one sample record.",
    tags={"urbanpulse/workload": "source_health"},
)

nyc311_incremental_job = dg.define_asset_job(
    "nyc311_incremental_job",
    selection=dg.AssetSelection.assets(nyc311_bronze_incremental, nyc311_silver_requests_current).without_checks(),
    description="Publish incremental Bronze and apply all eligible observations to Silver.",
    tags={**WRITER_TAGS, "urbanpulse/workload": "incremental"},
)

nyc311_historical_job = dg.define_asset_job(
    "nyc311_historical_job",
    selection=dg.AssetSelection.assets(nyc311_bronze_requests),
    description="Publish one completed New York creation day per run. Run Silver separately.",
    tags={"urbanpulse/workload": "historical"},
)

nyc311_silver_recovery_job = dg.define_asset_job(
    "nyc311_silver_recovery_job",
    selection=dg.AssetSelection.assets(nyc311_silver_requests_current).without_checks(),
    description="Apply pending daily and incremental observations without contacting NYC.",
    tags={**WRITER_TAGS, "urbanpulse/workload": "silver_recovery"},
)

nyc311_quality_job = dg.define_asset_job(
    "nyc311_quality_job",
    selection=dg.AssetSelection.checks_for_assets(
        nyc311_bronze_incremental, nyc311_silver_requests_current,
    ),
    description="Check local Bronze and Silver without materializing assets.",
)

nyc311_analytics_job = dg.define_asset_job(
    "nyc311_analytics_job",
    selection=dg.AssetSelection.assets(dbt_analytics),
    description="Build Gold models and run dbt tests against existing Silver data.",
    tags={**WRITER_TAGS, "urbanpulse/workload": "analytics"},
)

NYC311_JOBS = (
    nyc311_analytics_job,
    nyc311_quality_job,
    nyc311_source_health_job,
    nyc311_incremental_job,
    nyc311_historical_job,
    nyc311_silver_recovery_job,
)
