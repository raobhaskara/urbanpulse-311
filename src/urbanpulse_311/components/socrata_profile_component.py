"""Register NYC 311 assets without contacting Socrata during discovery."""

import dagster as dg
from dagster_dbt import DbtCliResource

from urbanpulse_311.assets.bronze_incremental import nyc311_bronze_incremental
from urbanpulse_311.assets.bronze_requests import nyc311_bronze_requests
from urbanpulse_311.assets.dbt_analytics import analytics_project, dbt_analytics
from urbanpulse_311.assets.silver_requests import nyc311_silver_requests_current
from urbanpulse_311.assets.source_profile import nyc311_source_profile
from urbanpulse_311.checks import NYC311_CHECKS
from urbanpulse_311.failure_monitor import nyc311_run_failure_sensor
from urbanpulse_311.io_managers.parquet import BronzeParquetIOManager
from urbanpulse_311.jobs import NYC311_JOBS
from urbanpulse_311.resources.socrata import SocrataResource
from urbanpulse_311.schedules import build_schedules
from urbanpulse_311.sensors import nyc311_silver_catchup_sensor


class SocrataProfileComponent(dg.Component, dg.Model, dg.Resolvable):
    """Share the API resource and bind Bronze storage."""

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        return dg.Definitions(
            jobs=NYC311_JOBS,
            asset_checks=NYC311_CHECKS,
            schedules=build_schedules(),
            sensors=[nyc311_silver_catchup_sensor, nyc311_run_failure_sensor],
            assets=[
                nyc311_source_profile, nyc311_bronze_requests,
                nyc311_bronze_incremental, nyc311_silver_requests_current, dbt_analytics,
            ],
            resources={
                "socrata": SocrataResource(),
                "bronze_parquet": BronzeParquetIOManager(),
                "dbt": DbtCliResource(project_dir=analytics_project),
            },
        )
