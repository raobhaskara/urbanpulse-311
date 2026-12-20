# UrbanPulse 311

UrbanPulse 311 aims to make NYC 311 service requests easier to analyze by building a reproducible pipeline from public records to municipal service metrics.

**Phase 0 · Project foundation.** You can start Dagster locally, load the project and retain execution history across restarts. No NYC 311 data is downloaded or processed yet.

| Status | Technology and scope |
| --- | --- |
| Implemented | Python 3.12, uv, Dagster OSS, PowerShell launcher and SQLite orchestration metadata |
| Proposed | pytest smoke test for definition loading |
| Planned | NYC Open Data ingestion, Parquet and DuckDB analytics, dbt Core transformations, PostgreSQL and GitHub Actions |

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

For a fresh checkout before the foundation merges, clone the feature branch. Once merged, omit `--branch feature/project-foundation` to use the default branch.

```powershell
git clone --branch feature/project-foundation https://github.com/raobhaskara/urbanpulse-311.git
Set-Location urbanpulse-311
```

From the repository root, install the locked dependencies into `.venv` and check the environment. The Python pin selects 3.12. You can use `uv run` without activating the environment.

```powershell
uv sync --locked
uv run python --version
uv run dg --version
uv run dagster --version
```

## Validate the foundation

```powershell
uv lock --check
uv run dg check toml
uv run dg check defs
uv run dg list defs --json
```

The first three checks verify lockfile consistency, project configuration and definition loading. Expect six empty lists from the last command. Phase 0 has no registered assets, checks, jobs, resources, schedules or sensors.

**Testing proposal.** A future pytest smoke test would run `dg check defs` from the repository root and fail with the CLI output on a nonzero exit. It should continue to pass as definitions are added. No automated test is installed yet.

## Start Dagster with persistent history

```powershell
.\scripts\start-dagster.ps1
```

Wait for the webserver startup message, then open [Dagster](http://localhost:3000) and check that the `urbanpulse-311` code location loads. Leave the terminal open while developing.

The launcher sets `DAGSTER_HOME` to `$HOME\urbanpulse_runtime\dagster_home` outside the checkout. It copies [the instance template](config/dagster.yaml) only when the active file is missing, initializes SQLite, then starts the webserver and daemon. Later template changes require reviewing the active copy. Running `uv run dg dev` directly without a configured home can create temporary storage.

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
- [Launcher](scripts/start-dagster.ps1) manages local startup. [Tests](tests/) currently contains a package initializer.
- [Project status](PROJECT_STATUS.md) records validation evidence, limitations and the roadmap.

Use short-lived branches, Conventional Commits and pull requests into `main`. See [engineering instructions](AGENTS.md) for review and approval requirements.

## License

[MIT](LICENSE)
