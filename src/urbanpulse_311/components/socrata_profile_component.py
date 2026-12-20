"""Register the NYC 311 profile without contacting Socrata during discovery."""

import dagster as dg

from urbanpulse_311.assets.source_profile import nyc311_source_profile
from urbanpulse_311.resources.socrata import SocrataResource


class SocrataProfileComponent(dg.Component, dg.Model, dg.Resolvable):
    """Bind the NYC 311 profiling asset to its execution-scoped API resource."""

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        return dg.Definitions(
            assets=[nyc311_source_profile],
            resources={"socrata": SocrataResource()},
        )
