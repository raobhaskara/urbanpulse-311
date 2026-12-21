# UrbanPulse 311

UrbanPulse 311 aims to make NYC 311 service requests easier to analyze by building a reproducible pipeline from public records to municipal service metrics.

**Phase 3 · Daily partitions and historical backfills.** The [seven-day backfill](docs/partitions-backfills.md#phase-37-native-seven-day-backfill) published 76,388 distinct requests for December 11–17, 2026. See the [Phase 3 review](docs/phase-3-review.md) for acceptance evidence and memory measurement limits.

Select one completed New York day on `nyc311_bronze_requests`. Remove `source_date` from older run configurations. Bronze can run independently of the profile. Both share one NYC API slot on the configured instance. Backfills use one run per date. Rematerializing a day replaces its current Parquet file after validation. See the [partition guide](docs/partitions-backfills.md) for the empty-day policy and recovery steps.

| Status | Technology and scope |
| --- | --- |
| Implemented | Python 3.12, uv, Dagster OSS, PowerShell launcher and SQLite orchestration metadata |
| Implemented | HTTPX resource with offline pytest coverage |
| Implemented | Dagster component registration and offline definition-loading test |
| Implemented | Bounded daily extraction and PyArrow Parquet IO manager with offline integration tests |
| Planned | DuckDB analytics, dbt Core transformations, PostgreSQL and GitHub Actions |

## Set up on Windows

Use PowerShell with Git, Python 3.12 and uv. The installation command below requires WinGet. If uv is already installed, skip the first command. See the [uv installation guide](https://docs.astral.sh/uv/getting-started/installation/) for alternatives.

```powershell
winget install --id=astral-sh.uv -e
```

Open a new PowerShell window if the current one cannot find uv.

```powershell
uv --version
git --version
```

Clone the default branch for the latest merged version. To review Phase 3, use `git switch feature/nyc311-partitions-backfills` after cloning once the branch has been published. Local uncommitted work is unavailable in a fresh clone.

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

## Validate the project

```powershell
uv lock --check
uv run dg check toml
uv run dg check yaml
uv run dg check defs
uv run dg list defs --json
```

These checks verify the lockfile, TOML settings, component YAML and definition loading. The final command should list two executable assets (`nyc311_source_profile` in `source_monitoring` and `nyc311_bronze_requests` in `bronze`) and two resources (`socrata` and `bronze_parquet`). The other four lists are empty.

## Test the Socrata resource

Run `uv run --locked pytest -q` from the repository root. The tests initialize the [resource](src/urbanpulse_311/resources/socrata.py) through Dagster and replace the HTTP transport and retry delays. No credentials or live API calls are needed. Run `uv run --locked pytest -q tests/test_definitions.py` for the [discovery smoke test](tests/test_definitions.py) alone. It removes the token from the test environment and blocks DNS lookups and socket connections.

The resource supports metadata reads and explicit field samples (default one row, maximum ten) on NYC Open Data. At execution time it reads the optional `SOCRATA_APP_TOKEN` from the environment. For local dg commands, use [.env.example](.env.example) as a template for a private `.env` file. Leave the value blank for anonymous reads. Never put credentials in the template.

Transient failures have a four-attempt ceiling per request, including the first call. Backoff starts at two seconds with jitter. A server delay above 60 seconds fails the request for later handling.

## How the profile works

The [project entry point](src/urbanpulse_311/definitions.py) scans `defs/` and finds [the YAML instance](src/urbanpulse_311/defs/nyc311_source/defs.yaml). Its type points to [SocrataProfileComponent](src/urbanpulse_311/components/socrata_profile_component.py). The component supplies both assets, the shared `socrata` resource and the `bronze_parquet` IO manager.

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

```powershell
.\scripts\start-dagster.ps1
```

Wait for the webserver startup message, then open [Dagster](http://localhost:3000) and check that the `urbanpulse-311` code location loads. Leave the terminal open while developing.

The launcher sets `DAGSTER_HOME` to `$HOME\urbanpulse_runtime\dagster_home` outside the checkout. It copies [the instance template](config/dagster.yaml) only when the active file is missing, initializes SQLite and verifies the [single NYC API slot](docs/partitions-backfills.md#phase-35-backfill-policy-and-concurrency) before starting the webserver and daemon. Later template changes require reviewing the active copy. Running `uv run dg dev` directly without a configured home can create temporary storage.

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
