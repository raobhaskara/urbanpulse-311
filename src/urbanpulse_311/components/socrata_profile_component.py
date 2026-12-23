"""Register NYC 311 assets without contacting Socrata during discovery."""

import dagster as dg

from urbanpulse_311.assets.bronze_incremental import nyc311_bronze_incremental
from urbanpulse_311.assets.bronze_requests import nyc311_bronze_requests
from urbanpulse_311.assets.silver_requests import nyc311_silver_requests_current
from urbanpulse_311.assets.source_profile import nyc311_source_profile
from urbanpulse_311.io_managers.parquet import BronzeParquetIOManager
from urbanpulse_311.resources.socrata import SocrataResource


class SocrataProfileComponent(dg.Component, dg.Model, dg.Resolvable):
    """Share the API resource and bind Bronze storage."""

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        return dg.Definitions(
            assets=[
                nyc311_source_profile, nyc311_bronze_requests,
                nyc311_bronze_incremental, nyc311_silver_requests_current,
            ],
            resources={"socrata": SocrataResource(), "bronze_parquet": BronzeParquetIOManager()},
        )
