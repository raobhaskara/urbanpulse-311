# UrbanPulse 311

[![UrbanPulse CI](https://github.com/raobhaskara/urbanpulse-311/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/raobhaskara/urbanpulse-311/actions/workflows/ci.yml)

**NYC service-request analytics with a traceable path from public API to dashboard.**

A request opened in July can close in December. Counting requests by the date they were updated would move July demand into December. UrbanPulse uses creation dates for historical reporting and source update timestamps to discover changes. It keeps the original observations so a failed downstream load can be replayed locally.

[Architecture](docs/architecture.md) · [Acceptance checks](docs/v1-acceptance.md) · [Setup](#quick-start) · [Version 1.0.0 notes](CHANGELOG.md) · [GitHub releases](https://github.com/raobhaskara/urbanpulse-311/releases)

**[▶ Watch the project demo on YouTube (9 minutes)](https://youtu.be/IN-7bvvhaZc)**

[![UrbanPulse 311 video walkthrough of the NYC data pipeline with Dagster, dbt and AI](docs/images/urbanpulse-demo.png)](https://youtu.be/IN-7bvvhaZc)

## What the pipeline demonstrated

| Recorded exercise | Result | Evidence |
| --- | --- | --- |
| Historical backfill | 990,804 distinct requests in DuckDB across a 90-day backfill | [Backfill validation](docs/partitions-backfills.md#live-90-day-validation) |
| Separate Docker run | 11,212 historical requests plus 4,036 incremental inserts reconciled to 15,248 distinct requests in Silver and Gold | [Six-job walkthrough](docs/docker-deployment.md#phase-94-live-demonstration) |
| Quality investigation in that Docker run | All six jobs succeeded. Thirteen checks passed and one flagged seven requests with a closure before creation. | [Quality rules](docs/data-quality-reconciliation.md) |
| Version 1.0 validation | 494 local offline tests passed at full-suite collection. Hosted PR checks passed on Linux. | [CI run](https://github.com/raobhaskara/urbanpulse-311/actions/runs/51996751468) · [Test record](PROJECT_STATUS.md) |

These exercises used different runtimes. A new checkout starts empty. All metrics describe loaded records. An absent date has unknown volume, and even a represented date can be incomplete.

## How it works

```mermaid
flowchart LR
    NYC["NYC 311 API"] --> D["Dagster jobs"]
    D --> B["Bronze · Parquet"]
    D <--> W[("SQLite checkpoint")]
    B --> S["Silver · DuckDB"]
    S --> G["Gold · dbt models"]
    G --> UI["Streamlit"]
    D -->|Runs and checks| UI
    UI --> A["Optional AI assistant"]
    A -->|Read-only SQL| G
    A -->|Read-only GraphQL| D
```

- **Bronze** preserves daily and incremental observations with manifests. A source-driven watermark and one-hour overlap support repeat scans.
- **Silver** keeps one current row per request. Updates and processing receipts commit together. Conflicting versions with the same timestamp require investigation.
- **Gold** uses dbt to produce a staging view, a request fact table and three marts for daily volume, boroughs and agency performance.
- **Operations** combines native Dagster checks, dbt tests and run history. The optional Strands assistant can query Gold and investigate failures through six read-only tools.

### Asset lineage

[![Dagster lineage from source monitoring through both Bronze paths to Silver, staging, fact and three Gold marts](docs/images/dagster-lineage.png)](docs/images/dagster-lineage.png)

<details>
<summary>Inspect a historical partition and its row count</summary>

The October 13, 2026 creation window ends at the start of October 14. The expected and materialized counts both equal 11,564. This local instance has five materialized dates, separate from the 90-day exercise above.

[![Dagster partition metadata for October 13 with matching expected and materialized row counts](docs/images/historical-partitions.png)](docs/images/historical-partitions.png)

</details>

## Explore the dashboard

[![Business Analytics showing daily demand, borough totals and request status for December 1–23, 2026](docs/images/business-analytics.png)](docs/images/business-analytics.png)

*Local Gold data for December 1–23, 2026. Of 253,158 loaded requests, 76.38% were marked closed at refresh. Select a dashboard screenshot to open the full-resolution PNG.*

| Page | Try this |
| --- | --- |
| Business Analytics | Filter by borough and month. Compare the Open status with all requests that are not closed. |
| Pipeline Health | Compare the latest successful job with the last actual Bronze publication and downstream refreshes. |
| Data Quality | Inspect a warning, open its investigation SQL and identify which rows affect a metric. |
| AI Assistant | Ask “Which day had the most requests?” or “Which steps failed in the last seven days?” Expand technical details to inspect evidence. |

<details>
<summary>AI Assistant · Rank agencies by request volume</summary>

The question specifies the same December 1–23 window as the dashboard above. The assistant queries Gold independently of the dashboard filters.

[![Five agencies ranked by loaded requests, led by NYPD with 101,515](docs/images/ai-business-analytics.png)](docs/images/ai-business-analytics.png)

</details>

<details>
<summary>AI Assistant · Investigate a failed incremental run</summary>

The assistant found a failed run and inspected its step diagnostics. It reported a missing initial starting point and suggested checks without retrying the job.

[![Failure investigation showing the failed Bronze step and two completed read-only tools](docs/images/ai-failure-investigation.png)](docs/images/ai-failure-investigation.png)

</details>

<details>
<summary>Data Quality · Distinguish passed checks from missing evaluations</summary>

In this local session nine dbt tests passed. Five native checks had no evaluation for the latest materializations. The earlier Docker exercise used a different instance.

[![Data Quality showing 14 registered checks, nine passed and five not evaluated](docs/images/data-quality.png)](docs/images/data-quality.png)

</details>

## Quick start

Clone the repository and run commands from its root.

```powershell
git clone https://github.com/raobhaskara/urbanpulse-311.git
Set-Location urbanpulse-311
```

### Docker · core dashboard

Use Docker Desktop with Linux containers and Engine 28 or later for localhost isolation.

```powershell
docker compose build dagster
docker compose up -d --wait --wait-timeout 150
```

Open [Dagster on 3001](http://127.0.0.1:3001) and [Streamlit on 8502](http://127.0.0.1:8502). Follow the [first-run guide](docs/docker-deployment.md#first-run-with-empty-volumes) to populate the separate Docker volumes. Stop with `docker compose down` to retain data. The image omits the optional AI dependencies.

### Windows setup

Use PowerShell, Git, Python 3.12 and [uv](https://docs.astral.sh/uv/getting-started/installation/). If needed, install uv with `winget install --id=astral-sh.uv -e` and reopen PowerShell.

```powershell
uv sync --locked
uv run --locked dbt parse --project-dir analytics --profiles-dir analytics
uv run --locked dg check defs
.\scripts\start-dagster.ps1
```

Leave [Dagster on 3000](http://localhost:3000) running. In another terminal at the repository root, launch [Streamlit on 8501](http://localhost:8501).

```powershell
uv run --locked --group ai streamlit run dashboard/app.py
```

Omit `--group ai` for the core dashboard. For AI, configure [Ollama or OpenAI](docs/ai-reliability-agent.md) before launch. Ollama defaults to `qwen3:4b`. OpenAI requests incur charges and can share questions, recent context, small query results and sanitized run evidence. Keep keys in a private, ignored `.env` using [.env.example](.env.example) as a guide.

### Populate an empty runtime

In Dagster **Jobs**, launch each job separately and wait for success. The first two jobs contact [NYC Open Data](https://data.cityofnewyork.us/d/erm2-nwe9). Schedules and sensors start disabled on a fresh instance.

1. Run `nyc311_source_health_job` to inspect the source.
2. Run `nyc311_historical_job` for one completed New York date.
3. Run `nyc311_silver_recovery_job` to apply the published observation.
4. Run `nyc311_analytics_job` to build Gold and execute dbt tests. Refresh Business Analytics.

For the incremental and quality demonstration, review the [initial scan window](docs/partitions-backfills.md#manual-incremental-bronze) before running `nyc311_incremental_job`. Its first scan defaults to midnight UTC 14 days before the run date. Rebuild Gold and run `nyc311_quality_job` after incremental Bronze exists. Close external DuckDB writers before running jobs.

### Offline verification

After installing dependencies and generating the dbt manifest, run the following from the repository root.

```powershell
uv sync --locked --group ai
uv run --offline --no-sync python -m pytest -q tests --tb=short --show-capture=no
```

Tests use fixtures and mocked providers. [GitHub Actions](.github/workflows/ci.yml) also validates definitions and builds the Docker image.

### Interpret publication freshness

In Dagster, open a saved `nyc311_source_profile` materialization and compare `profiled_at`, `publication_timestamp`, `publication_age_hours` and `freshness_status`. The [source contract](src/urbanpulse_311/contracts/nyc311.py) measures the age of the dataset's `rowsUpdatedAt` marker. This cannot establish row-level completeness. Viewing saved results is offline. Materializing the profile again contacts NYC.

### Windows troubleshooting

<details>
<summary>Local storage, compute logs and shutdown</summary>

The launcher keeps Dagster history under `$HOME\urbanpulse_runtime\dagster_home`. Data defaults to `$HOME\urbanpulse_runtime\data`. Set `URBANPULSE_DATA_ROOT` consistently for Dagster, dbt and Streamlit to override the data directory. The dashboard and backfill client use `http://127.0.0.1:3000/graphql` unless `URBANPULSE_DAGSTER_GRAPHQL_URL` is set. Only target a trusted instance.

- **Compute logs.** The tested Windows environment disabled raw stdout and stderr capture. Structured Dagster events persisted across restart. The warning suggested `PYTHONLEGACYWINDOWSSTDIO`. This workaround remains unverified and the launcher leaves it unset unless already configured.
- **Shutdown.** Press Ctrl+C in the launcher terminal. In earlier testing, child processes sometimes kept port 3000 open. If the port stays occupied, inspect the listener and its command line before restarting.

```powershell
Get-NetTCPConnection -LocalPort 3000 -State Listen -ErrorAction SilentlyContinue |
    ForEach-Object {
        Get-CimInstance Win32_Process -Filter "ProcessId = $($_.OwningProcess)" |
            Select-Object ProcessId, ParentProcessId, Name, CommandLine
    }
```

Only stop a process after confirming it belongs to this checkout. Avoid terminating all Python processes. Keep command-line output private if it contains credentials.

</details>

## Engineering guides

- [Source contract](docs/source-analysis.md) · [Bronze storage](docs/bronze-ingestion.md) · [Daily backfills](docs/partitions-backfills.md)
- [Incremental recovery](docs/incremental-ingestion-design.md) · [Jobs and automation](docs/jobs-schedules-sensors.md) · [Quality checks](docs/data-quality-reconciliation.md)
- [dbt analytics](docs/dbt-analytics.md) · [Dashboard](docs/streamlit-dashboard.md) · [Live acceptance](docs/v1-acceptance.md)
- [Project evidence](PROJECT_STATUS.md) · [Deferred scope](docs/deferred-features.md) · [Contribution workflow](AGENTS.md)

## License

[MIT](LICENSE)
