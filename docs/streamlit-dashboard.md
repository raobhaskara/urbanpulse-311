# UrbanPulse 311 dashboard

Business Analytics reads the existing `gold.fct_311_requests` table. Use the same absolute `URBANPULSE_DATA_ROOT` as ingestion or keep the default under your home directory. Pipeline Health and Data Quality use the local Dagster webserver. Business Analytics works independently.

From the repository root in PowerShell, install the locked environment on a fresh checkout with `uv sync --locked`, then run:

```powershell
uv run streamlit run dashboard/app.py
```

Open [localhost:8501](http://localhost:8501). Switch between Business Analytics, Pipeline Health and Data Quality. A dash means unavailable. The app listens on the loopback interface. Stop it with Ctrl+C.

## Business Analytics

Use the inclusive creation-date range and borough and agency selectors together. Empty selections include every category. Reset restores all dates and categories. The aggregate query groups Gold by date, borough, agency and status before closing DuckDB. The filters operate in memory because the individual marts do not retain all three dimensions.

Open means the literal Open status. Closure rate counts Closed requests over all selected requests. Average hours uses total valid resolution hours divided by the number of measured requests. The source history is partial. Missing days appear as gaps. A date with observations can still be incomplete.

Refresh clears the five-minute data cache and reads Gold again. It does not run dbt. The read timestamp is separate from the newest source update in Gold. An update older than 48 hours triggers an advisory. Neither timestamp establishes the last successful pipeline run. When another writer holds the file, wait for it to finish and select Refresh. A successfully queried empty table has zero rows. Missing data and undefined rates show a dash.

## Pipeline Health

Start the existing Dagster instance with `.\scripts\start-dagster.ps1` in a second PowerShell window if needed. Open **Pipeline Health** and select **Refresh**. The page queries the local GraphQL endpoint on port 3000 with a six-second HTTP timeout. Results are cached for 30 seconds and refreshed on demand or on the next rerun after expiry. No daemon, schedule or job is started by the dashboard.

- Counts cover recognized jobs and direct UrbanPulse asset selections in the latest 50 instance runs. Success rate divides successes by successes plus failures. Active includes starting, started and canceling runs. Durations exclude queue time. Missing timing is shown as a dash.
- Ingestion is the last successful named incremental job, including successful skips. Bronze shows the latest published or recovered incremental event among the last 25 materializations. Empty and skipped scans do not count as writes.
- Silver shows the last materialization. Gold shows the last successful named analytics job. Expand Gold materializations to inspect the individual models. Standalone dbt builds do not record these Dagster events.
- Times are UTC. Fresh means a processing event occurred within 48 hours. This is a dashboard convention, not a guarantee of source completeness. Job success does not imply that every non-blocking check passed.
- If Dagster is offline, refresh after restoring the webserver. The page does not read internal Dagster tables or display error logs.

## Data Quality

Open **Data Quality** with the local Dagster webserver running. The cards summarize all registered checks on the monitored assets. Filter the table by type or result, then choose a check under **Inspect a check**. Failed assertions appear first, followed by warnings. The page shows only selected diagnostic fields and copyable SQL when present. It never runs the SQL. Receipt and Bronze queries are diagnostics for the Python validations.

The page requests the execution applicable to each asset's latest materialization. A successful assertion passes even if its configured severity is ERROR. An unsuccessful assertion is a warning for WARN and a failure for ERROR. No matching execution means Not evaluated. An execution without a usable evaluation appears separately as Unavailable. Results may have different UTC evaluation times. A service outage or incomplete asset inventory produces dashes. Refresh bypasses the 60-second cache without launching checks.

## Local walkthrough

1. Filter Business Analytics to one borough and a short date range. Drag across the daily chart to zoom. Double-click to restore the axes.
2. Compare the last successful ingestion with Bronze publication. A successful skip can leave the publication timestamp unchanged.
3. Filter Data Quality to warnings. Choose a check to inspect its diagnostic SQL when available. **Result** reports what happened. **Failure severity** describes how an unsuccessful assertion is classified.

Keep the server bound to localhost. If an old preview setting blocks startup, run `Remove-Item Env:URBANPULSE_DASHBOARD_MODE` in PowerShell.

Run the offline navigation tests with `uv run pytest -q tests/test_dashboard.py tests/test_dashboard_business.py tests/test_dashboard_health.py tests/test_dashboard_quality.py`.
