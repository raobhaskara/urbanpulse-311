# UrbanPulse 311

UrbanPulse 311 turns NYC 311 service requests into municipal service metrics. Dagster orchestrates daily backfills and incremental API reads, Bronze stores Parquet observations, DuckDB maintains Silver current state, and dbt builds Gold models for Streamlit.

## Run with Docker

With Docker Desktop running Linux containers (Engine 28 or later), run these commands from the repository root.

```powershell
docker compose build dagster
docker compose up -d --wait --wait-timeout 150
```

Open [Dagster](http://127.0.0.1:3001) and [Streamlit](http://127.0.0.1:8502). A fresh checkout starts with empty volumes and stopped automation. Follow the [first-run guide](docs/docker-deployment.md#first-run-with-empty-volumes) to populate the dashboard. Use `docker compose down` to remove containers while retaining local data.

The [recorded Docker demonstration](docs/docker-deployment.md#phase-94-live-demonstration) reconciled 15,248 distinct requests across Silver and Gold. Six jobs succeeded. Thirteen checks passed and one warned about seven closure dates before creation. This sample covers a subset of NYC records.

## Development history and manual operations

The separate [Windows development runtime](docs/partitions-backfills.md#incremental-only-development-reset) started with 203,023 incremental records after an earlier reset.

**Phase 5.1 · Manual jobs.** See [job selection and launch guidance](docs/jobs-schedules-sensors.md#51-explicit-asset-jobs). [Phase 5.2 schedules](docs/jobs-schedules-sensors.md#52-schedules) are stopped by default. The incremental job is configured for every two hours and source health for every six hours in UTC. The [Silver catch-up sensor](docs/jobs-schedules-sensors.md#53-silver-catch-up-sensor) defaults to stopped and checks pending observations at a minimum interval of five minutes when enabled.

**Phase 4 · Incremental ingestion and Silver current state.** See [Silver processing](docs/incremental-ingestion-design.md#46-duckdb-silver-current-state) for implementation details. The [live 90-day backfill](docs/partitions-backfills.md#live-90-day-validation) loaded 990,804 distinct requests into DuckDB. December 20, 2026 may have incomplete source coverage. The [incremental scan engine](docs/incremental-ingestion-design.md#44-source-driven-scan) uses a fixed exclusive UTC end on every page. Phase 4.8 changes have offline coverage. The earlier live trial predates these changes. The [incremental publisher](docs/partitions-backfills.md#manual-incremental-bronze) is registered. Silver consumes promoted daily observations and committed incremental updates. See [combined and Silver-only runs](docs/partitions-backfills.md#silver-catch-up). The [seven-day backfill](docs/partitions-backfills.md#phase-37-native-seven-day-backfill) published 76,388 distinct requests for December 11–17, 2026. See the [Phase 3 review](docs/phase-3-review.md) for acceptance evidence and memory measurement limits.

Preview the initial 90 completed New York days or a later historical month.
Both previews are offline. The [backfill guide](docs/partitions-backfills.md#initial-90-days-and-later-months)
explains how to submit a combined immutable Bronze and Silver backfill.

```powershell
uv run --locked --offline python -m urbanpulse_311.backfill
uv run --locked --offline python -m urbanpulse_311.backfill --month 2025-11
```

Select a completed date on `nyc311_bronze_requests` and click Materialize. Each run publishes a separate observation. Select Silver in the same backfill or materialize `nyc311_silver_requests_current` afterward. Both use the default storage configuration. See the [partition guide](docs/partitions-backfills.md).

| Status | Technology and scope |
| --- | --- |
| Implemented | Python 3.12, uv, Dagster OSS, PowerShell launcher and SQLite orchestration metadata |
| Implemented | HTTPX resource with offline pytest coverage |
| Implemented | Dagster component registration and offline definition-loading test |
| Implemented | Bounded daily extraction and PyArrow Parquet IO manager with offline integration tests |
| Implemented | Incremental Bronze extraction and DuckDB Silver upserts with offline integration tests |
| Verified | [Isolated live incremental sync and replay](docs/incremental-ingestion-design.md#47-live-incremental-validation) |
| Implemented | [Gold analytics with dbt and Dagster](docs/dbt-analytics.md) |
| Implemented | [Streamlit Business Analytics](docs/streamlit-dashboard.md) with read-only Gold queries, filters and Plotly charts |
| Implemented | [Pipeline Health](docs/streamlit-dashboard.md#pipeline-health) with read-only Dagster GraphQL history and processing freshness |
| Implemented | [Data Quality dashboard](docs/streamlit-dashboard.md#data-quality) with native and dbt evaluations, filters and diagnostic SQL |
| Implemented | [GitHub Actions workflow](.github/workflows/ci.yml) for locked installs, manifest generation, definition checks, tests and Docker validation |
| Implemented | [Local Strands and Ollama example](docs/ai-reliability-agent.md) with Pydantic validation and token metrics |
| Planned | Cross-publication validation |

The [local failure monitor](docs/jobs-schedules-sensors.md#54-local-failure-monitoring) defaults to stopped. When enabled, it logs recovery guidance in Dagster sensor ticks without submitting retries or sending external alerts.

## Roadmap

- Phase 8 — Local Streamlit and Plotly dashboard. Run `uv run streamlit run dashboard/app.py` from the repository root, then open [localhost:8501](http://localhost:8501). Start Dagster for Pipeline Health and Data Quality.
- Phase 9 — [Start Docker Compose](docs/docker-deployment.md#start-both-services) for isolated Dagster (port 3001) and Streamlit (port 8502). The [live demonstration](docs/docker-deployment.md#phase-94-live-demonstration) verified 15,248 requests through Gold and persistence across container recreation. Demo data stays in local volumes. [CI](docs/docker-deployment.md#github-actions-ci) validates branch pushes and pull requests into `main`.
- Phase 10.1 — Local question answering with Strands and Qwen3. Diagnostic tools and live pipeline access remain outside this milestone.
- Phase 11 — Performance benchmarks, portfolio video and résumé.

SQLite, Dagster and DuckDB remain the storage and orchestration stack.

## Optional Strands agent

Run `uv run --locked --group ai streamlit run dashboard/app.py` and open
[AI Assistant](docs/streamlit-dashboard.md#ai-assistant) for analytics and contextual follow-ups.
Choose a Business Analytics, Pipeline Health or Failure Investigation suggestion,
edit it and press Enter. Enable **Show technical details** for SQL, sanitized
Dagster evidence, tool calls and token usage. Monitoring requires a running Dagster webserver.
The other three pages work without AI dependencies.

The [analytics CLI](docs/ai-reliability-agent.md) accepts a question, displays generated SQL and returns a Gold result with a model explanation. OpenAI mode sends the catalog and result rows to the provider.

See the [OpenAI setup](docs/ai-reliability-agent.md) for paid API use and the manual Gold SQL demonstration. Ollama remains the default for fresh checkouts.

With Ollama running and `qwen3:4b` installed locally, ask the example question from the repository root.

```powershell
uv run --locked --group ai python -m urbanpulse_311.agent
```

The agent explains a watermark and checkpoint without reading pipeline data. See the [line-by-line walkthrough](docs/ai-reliability-agent.md) for environment settings, example output and offline tests. The existing dashboard and Docker services do not require the AI group.

## Runtime settings

Existing Windows startup commands work without new settings. For an explicit data directory, set `URBANPULSE_DATA_ROOT` to the same absolute path for ingestion, dbt and Streamlit. Otherwise Python uses the home directory and dbt checks `USERPROFILE` then `HOME` for the default `urbanpulse_runtime/data` directory.

The dashboard and manual backfill client use `http://127.0.0.1:3000/graphql` by default. Set `URBANPULSE_DAGSTER_GRAPHQL_URL` in the process environment before startup to target a trusted Dagster instance. This also determines where an explicitly launched backfill runs. See [runtime configuration](docs/docker-deployment.md).

## Set up on Windows

Incremental Bronze starts at midnight UTC 14 days before the first run date with a 60-minute overlap, 1,000 rows per page and a 600-second deadline. Review the [upgrade and recovery instructions](docs/partitions-backfills.md#manual-incremental-bronze) before the first run on an existing ledger. Click Materialize directly. Each fresh run scans the overlap by default. For a different starting point, set `NYC311_INCREMENTAL_FLOOR_UTC` in `.env` before the first run.

Use PowerShell with Git, Python 3.12 and uv. The installation command below requires WinGet. If uv is already installed, skip the first command. See the [uv installation guide](https://docs.astral.sh/uv/getting-started/installation/) for alternatives.

```powershell
winget install --id=astral-sh.uv -e
```

Open a new PowerShell window if the current one cannot find uv.

```powershell
uv --version
git --version
```

Clone the default branch for the latest merged version. To review Phase 4, use `git switch feature/nyc311-incremental-ingestion` after cloning once the branch has been published. Local uncommitted work is unavailable in a fresh clone.

```powershell
git clone https://github.com/raobhaskara/urbanpulse-311.git
Set-Location urbanpulse-311
```

From the repository root, install the locked dependencies into `.venv` and check the environment. The Python pin selects 3.12. You can use `uv run` without activating the environment.

```powershell
uv sync --locked
uv run python --version
uv run dg --version
uv run dagster --version
```

Generate the local dbt manifest before running Dagster or tests. Repeat after changing dbt definitions. See the [analytics walkthrough](docs/dbt-analytics.md).

```powershell
uv run dbt parse --project-dir analytics --profiles-dir analytics
```

## Validate the project

```powershell
uv lock --check
uv run dg check toml
uv run dg check yaml
uv run dg check defs
uv run dg list defs --json
```

These checks verify the lockfile, TOML settings, component YAML and definition loading. The final command should list four named jobs, four executable assets (`nyc311_source_profile` in `source_monitoring`, `nyc311_bronze_requests` and `nyc311_bronze_incremental` in `bronze` and `nyc311_silver_requests_current` in `silver`) and two resources (`socrata` and `bronze_parquet`).

## Test the Socrata resource

Run `uv run --locked pytest -q` from the repository root. The tests initialize the [resource](src/urbanpulse_311/resources/socrata.py) through Dagster and replace the HTTP transport and retry delays. No credentials or live API calls are needed. Run `uv run --locked pytest -q tests/test_definitions.py` for the [discovery smoke test](tests/test_definitions.py) alone. It removes the token from the test environment and blocks DNS lookups and socket connections.

The resource supports metadata reads and explicit field samples (default one row, maximum ten) on NYC Open Data. At execution time it reads the optional `SOCRATA_APP_TOKEN` from the environment. For local dg commands, use [.env.example](.env.example) as a template for a private `.env` file. Leave the value blank for anonymous reads. Never put credentials in the template.

Transient failures have a four-attempt ceiling per request, including the first call. Backoff starts at two seconds with jitter. A server delay above 60 seconds fails the request for later handling.

## How the profile works

The [project entry point](src/urbanpulse_311/definitions.py) scans `defs/` and finds [the YAML instance](src/urbanpulse_311/defs/nyc311_source/defs.yaml). Its type points to [SocrataProfileComponent](src/urbanpulse_311/components/socrata_profile_component.py). The component supplies all four assets, the shared `socrata` resource and the `bronze_parquet` IO manager.

Discovery makes the asset available in the catalog without executing it. After starting or reloading the code location, look under `source_monitoring`. The first live run succeeded on December 20, 2026. View the latest materialization to inspect its metadata without querying NYC again. During execution the profile follows these steps.

1. **Check the schema.** The [source contract](src/urbanpulse_311/contracts/nyc311.py) verifies the dataset ID, nine required columns and their types. It resolves the identifier column by ID to `unique_key`. This checks key configuration only. A closing date may be absent on an open request even though its column must exist.
2. **Check publication age.** Compare `rowsUpdatedAt` with UTC. Through 36 hours is healthy, over 36 through 48 warns, and over 48 fails by default. These are configurable operational thresholds. A timestamp over five minutes ahead fails. Recent publication cannot guarantee complete business data.
3. **Probe one row.** The [asset](src/urbanpulse_311/assets/source_profile.py) asks the resource for the key, creation time and hidden Socrata update time. A blank key or invalid timestamp fails the run. It never counts the table.
4. **Report the result.** A successful call returns typed metadata for the Dagster event log. Failures identify the stage without including row contents. The resource handles HTTP retries and the asset has zero retries.

See [offline examples](tests/test_source_profile.py) for how to simulate a stale publication, a missing column and a failed API call.

## Interpret publication freshness

In the asset catalog, open `source_monitoring` → `nyc311_source_profile` and select a materialization. Read `profiled_at` alongside `publication_timestamp`, `publication_age_hours` and `freshness_status`. Viewing these values does not call NYC. Materializing again makes new requests.

The [contract](src/urbanpulse_311/contracts/nyc311.py) converts the dataset's `rowsUpdatedAt` Unix seconds to UTC and subtracts that time from the profile check time. On December 20, 2026, the check at 18:45:14 UTC saw a publication time of 02:33:01 UTC, about 16 hours and 12 minutes earlier.

| Publication age at check time | Default behavior |
| --- | --- |
| Up to and including 36 hours | HEALTHY, continue to the one-row probe |
| Over 36 through 48 hours | WARNING, log the delay and continue to the probe |
| Over 48 hours | Fail before the probe and inspect the failed run for details |

The age thresholds are configurable through `warning_hours` and `stale_hours`. They allow extra time around the expected daily refresh and are project policy. Missing or invalid timestamps fail. Up to five minutes of clock skew counts as zero age. Larger future offsets fail.

This manual check records a snapshot. A previous HEALTHY result can remain visible after a later run fails, so check the latest run status too. An update to an old request can make the publication recent even if today's requests are missing. The profile does not prove completeness, validate every key or run continuously.

## Start Dagster with persistent history

Review the [Windows restart checklist](docs/jobs-schedules-sensors.md#windows-restart-checklist) before restarting after downtime. Stored trigger settings and queued runs can survive a restart.

```powershell
.\scripts\start-dagster.ps1
```

Wait for the webserver startup message, then open [Dagster](http://localhost:3000) and check that the `urbanpulse-311` code location loads. Leave the terminal open while developing.

The launcher sets `DAGSTER_HOME` to `$HOME\urbanpulse_runtime\dagster_home` outside the checkout. It copies [the instance template](config/dagster.yaml) only when the active file is missing, initializes SQLite and verifies the [API and Silver slots](docs/jobs-schedules-sensors.md#55-concurrency-and-duplicate-prevention) before starting the webserver and daemon. Existing instances require a [queue configuration review](docs/jobs-schedules-sensors.md#existing-instance-setup-before-activation) before activation. Running `uv run dg dev` directly without a configured home can create temporary storage.

| Location under DAGSTER_HOME | Purpose |
| --- | --- |
| `dagster.yaml` | Active instance configuration |
| `history/` | SQLite run records and event logs |
| `schedules/` | Schedule and sensor state |
| `storage/` | Local execution artifacts as needed |

## Windows troubleshooting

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

## Repository and workflow

- [Definitions entry point](src/urbanpulse_311/definitions.py) loads [project definitions](src/urbanpulse_311/defs/).
- [Project configuration](pyproject.toml) and [lockfile](uv.lock) describe the Python environment.
- [Launcher](scripts/start-dagster.ps1) manages local startup. [Tests](tests/) cover the resource, contract, asset and discovery with synthetic fixtures.
- [Project status](PROJECT_STATUS.md) records validation evidence, limitations and the roadmap.

Use short-lived branches, Conventional Commits and pull requests into `main`. See [engineering instructions](AGENTS.md) for review and approval requirements.

## License

[MIT](LICENSE)
