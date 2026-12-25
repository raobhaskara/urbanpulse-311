"""Expose the existing dbt project as a single pooled Dagster execution step."""

from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from ..concurrency import SILVER_POOL

ANALYTICS_DIR = Path(__file__).resolve().parents[3] / "analytics"
analytics_project = DbtProject(project_dir=ANALYTICS_DIR, profiles_dir=ANALYTICS_DIR)

# Keep definition discovery offline. Generate the ignored manifest with dbt parse.
if not analytics_project.manifest_path.is_file():
    raise FileNotFoundError(
        "Missing analytics/target/manifest.json. From the repository root run "
        "uv run dbt parse --project-dir analytics --profiles-dir analytics"
    )


class GoldTranslator(DagsterDbtTranslator):
    """Group dbt models while preserving the upstream Silver asset mapping."""

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str | None:
        if dbt_resource_props["resource_type"] == "model":
            return "gold"
        return super().get_group_name(dbt_resource_props)


@dbt_assets(
    dagster_dbt_translator=GoldTranslator(),
    manifest=analytics_project.manifest_path,
    project=analytics_project,
    pool=SILVER_POOL,
)
def dbt_analytics(context: dg.AssetExecutionContext, dbt: DbtCliResource) -> Iterator:
    """Stream model materializations and dbt test evaluations into Dagster."""
    yield from dbt.cli(["build"], context=context).stream()
