# UrbanPulse 311 Gold analytics

See the [dbt and Dagster walkthrough](../docs/dbt-analytics.md) for setup, model lineage and writer coordination.

From this directory, run `uv run dbt parse --profiles-dir .` to generate the local manifest before loading Dagster. With Silver populated and other writers idle, run `uv run dbt build --profiles-dir .` to rebuild Gold and run the nine tests.
