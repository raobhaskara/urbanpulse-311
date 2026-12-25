# Gold analytics with dbt and Dagster

The dbt project uses the existing DuckDB file at `<data root>/silver/nyc311.duckdb`. In PowerShell, leave `URBANPULSE_DATA_ROOT` unset for the default `$HOME/urbanpulse_runtime/data`, or set the same absolute path for both processes. Confirm Silver exists before building. Close writable SQL clients and wait for other writers.

## Prepare a checkout

From the repository root, run these commands after cloning or changing dbt models, sources or tests. Parsing creates the ignored `analytics/target/manifest.json` that Dagster needs during discovery. It does not build tables. A missing manifest prevents the code location from loading.

```powershell
uv sync --locked
uv run dbt parse --project-dir analytics --profiles-dir analytics
uv run dg check defs
uv run pytest -q tests/test_dbt_analytics.py tests/test_definitions.py tests/test_jobs.py tests/test_checks.py
```

## Standalone execution

From `analytics`, use `uv run dbt debug --profiles-dir .` to inspect the connection. Use `uv run dbt build --profiles-dir .` to build and test in dependency order. Alternatively, `dbt run` creates models and `dbt test` tests existing relations. Pass the same profile directory to each. The latest standalone results are in `target/run_results.json`.

The staging view uses `source()` to read `main.silver_311_current`. The fact table uses `ref()` to read staging. Three marts aggregate the fact by creation date, borough and agency. Tables refresh on rebuild. Counts reflect loaded coverage and current status at refresh. Resolution averages exclude open requests and missing or inverted durations.

## Launch through Dagster

1. From the repository root, run `.\scripts\start-dagster.ps1` or reload the existing code location after parsing.
2. Inspect lineage from `nyc311_silver_requests_current` in `silver` to staging, fact and the three marts in `gold`. `GoldTranslator` sets the Dagster group for dbt models. The DuckDB schema is configured separately in `profiles.yml`. Reload the code location to see a group change. No table rebuild is needed.
3. Open **Jobs → nyc311_analytics_job → Launchpad**. Launch with defaults. This rebuilds Gold. It does not run ingestion or change checkpoints.
4. Inspect the run events for five model materializations and nine test evaluations on success. Open each asset's **Checks** tab. The independent `nyc311_quality_job` retains the five native checks.

`@dbt_assets` reads the manifest. The injected `DbtCliResource` runs dbt and streams events from one step using the existing single-slot Silver writer pool. The job shares the writer queue tag. Standalone dbt bypasses Dagster controls. Do not run it concurrently with Silver or another Gold build. No automation was enabled.
