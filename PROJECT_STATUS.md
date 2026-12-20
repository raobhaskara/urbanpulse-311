# UrbanPulse 311 project status

**Phase 1 — NYC 311 source exploration.** Foundation merged via [PR #1](https://github.com/raobhaskara/urbanpulse-311/pull/1). The [source analysis and proposed contract](docs/source-analysis.md) are ready for review. No ingestion code or business assets exist.

## 1. Project objective

Build an independent data engineering platform using public NYC 311 service requests. The long-term goal is reliable, observable ingestion and analysis of municipal service activity. The README describes the intended platform.

## 2. Current development environment and installed versions

Verified on Windows x64 using PowerShell, `uv --version`, and the project interpreter's package metadata.

| Component | Installed version |
| --- | --- |
| Python | 3.12.10 |
| uv | 0.13.17 |
| Dagster OSS | 1.13.35 |
| dagster-dg-cli | 1.13.35 |
| dagster-webserver | 1.13.35 |
| urbanpulse_311 | 0.1.0 |

## 3. Completed milestones

- **Project scaffold.** The installable package, Python pin, build settings and lockfile are present. The configuration and definitions checks passed.
- **Local development server.** Earlier startup checks confirmed that the UI API returned a loaded `urbanpulse-311` code location.
- **Persistent local instance.** The earlier restart test recovered the same successful run and event count. See section 8 for evidence and scope.
- **Foundation merge.** PR #1 merged into main at d059714.
- **Source profiling.** Public API reads covered the schema, key, daily volumes, pagination and modification timestamps. See section 8.

## 4. Current implementation status

Run `.\scripts\start-dagster.ps1` from the repository root to start local development. The launcher sets `DAGSTER_HOME` for the process, copies the template only if missing, initializes the instance and starts `uv run dg dev`. It restores prior environment settings on exit.

The Python entry point uses `@definitions` and `load_from_defs_folder`. The definitions directory contains only a package initializer. There is no source API client, ingestion, business data storage or transformation code.

## 5. Current repository structure

Local working tree, excluding Git internals, caches and the ignored virtual environment.

```text
urbanpulse-311/
├── .gitignore
├── .python-version
├── AGENTS.md
├── LICENSE
├── PROJECT_STATUS.md
├── README.md
├── config/dagster.yaml
├── docs/source-analysis.md
├── pyproject.toml
├── scripts/start-dagster.ps1
├── src/urbanpulse_311/
│   ├── __init__.py
│   ├── definitions.py
│   └── defs/__init__.py
├── tests/__init__.py
└── uv.lock
```

## 6. Architecture and technology decisions

**Implemented**

- One Dagster OSS project at the repository root. Hatchling builds the Python package from `src/`. Python is restricted to 3.12.x. uv manages the environment and lockfile.
- The CLI and webserver belong to the development dependency group. Dagster is the only direct runtime dependency.
- The launcher uses `$HOME\urbanpulse_runtime\dagster_home` outside the OneDrive repository. The empty YAML mapping selects Dagster defaults. SQLite stores run records, event history and automation state. Git excludes local runtime state, common credential files, logs, databases and downloaded datasets. Keep downloads under data/ or datasets/ and small test fixtures under tests/fixtures/.

**Planned** — Parquet and DuckDB for analytical data, dbt Core for transformations, PostgreSQL in a later phase, pytest for tests and GitHub Actions for CI. None has a project implementation yet.

## 7. Implemented Dagster assets, jobs, schedules, sensors and resources

| Registered type | Count |
| --- | ---: |
| Assets | 0 |
| Asset checks | 0 |
| Jobs | 0 |
| Schedules | 0 |
| Sensors | 0 |
| Resources | 0 |

The historical `urbanpulse_persistence_check` job ran outside the project. It explains the run history despite the empty registry.

## 8. Testing and validation results

**Source checks (2026-12-19 Pacific).** 23,545,271 rows and equally many distinct text keys. December 11–17 yielded 76,388 requests. Offset and cursor page two matched. All rows had Socrata update timestamps, but 111,361 shared one value. Historical requests showed recent changes. The [query log](docs/source-analysis.md) describes the limits of this evidence.

**Closure follow-up (2026-12-19 Pacific).** The update cursor matched offset pagination inside a 111,361-row timestamp group. In the September 11–17 creation cohort, 81 closed requests showed an agency action more than 30 days after closure. Existing keys were rechecked within one publication only. The cause of individual updates and reopening behavior remain unverified.

**Rechecked on 2026-12-19** using the installed environment without synchronizing dependencies.

| Command | Result |
| --- | --- |
| `uv run --no-sync dg check toml` | Passed project TOML validation |
| `uv run --no-sync dg check defs` | Component YAML validation and definition loading passed |
| `uv run --no-sync dg list defs --json` | Returned six empty lists, reflected in section 7 |

**Follow-up checks (2026-12-19).** The offline lockfile check, Dagster configuration and definition checks passed again. All six definition lists were empty. `git check-ignore -v example.p8` matched the new rule and `git ls-files -ci --exclude-standard` returned no tracked exclusions.

**Foundation review (2026-12-19).** Reviewed the 12 candidate files. The offline lockfile check passed for 105 packages. Corrected the branch in section 12 and removed trailing blank lines from `pyproject.toml`.

**Git hygiene review (2026-12-19).** All 25 exclusion and 11 tracking eligibility probes passed. Git reported no ignored files in the index. The dry run listed 12 intended changes. A limited pattern check found no common credential signatures in the 14 tracked or eligible files.

**Earlier local restart test on 2026-12-19.** Run `f44267b3-0ede-448d-a357-67b7e0a14331` retained status `SUCCESS` and 10 events across restart. The code location reloaded. SQLite `PRAGMA quick_check` returned `ok` for the run, event index, run-specific event and schedule databases.

The restart test was manual. This review did not repeat it or establish current server uptime. No automated test cases exist. The proposed first pytest smoke test would run `dg check defs` from the project root, enforce a timeout and report CLI output on failure. Schedule and sensor state transitions remain untested.

## 9. Known issues and technical debt

- The first SQLite startup encountered conflicting migration revisions during concurrent initialization. The launcher now initializes storage before services start. The earlier failed instance and empty temporary instance were retained outside the repository.
- Windows reported disabled stdout/stderr compute log capture. Structured events persisted. Earlier shell shutdown also left child processes listening on port 3000 until explicitly stopped. See [Windows troubleshooting](README.md#windows-troubleshooting) for diagnostics. The suggested `PYTHONLEGACYWINDOWSSTDIO` workaround remains unverified.
- Direct `uv run dg dev` without a configured home can create temporary storage. Later template edits require explicit reconciliation with the active instance file.

## 10. Pending tasks

- Compare successive publications for field changes, timestamps and deletions. Confirm timezone and review the proposed source contract.
- Add repeatable tests for startup and persistence. Investigate Windows compute log capture and clean shutdown.
- Agree on the initial NYC 311 data contract, ingestion boundaries and acceptance criteria before pipeline implementation.

## 11. Recommended next steps

1. Review closure exceptions and compare stable keys across separate daily publications.
2. Ask the architecture mentor to review the source identifier, stable record key, update semantics, pagination and replay strategy.
3. Obtain approval for a small first ingestion milestone with a fixture-based test and clear retry behavior. Later phases remain proposals.

## 12. Git branch and latest commit

- Current branch `feature/nyc311-source-exploration` starts at `d05971470b38f9311e0e04448a685a6b024da5c2`, the foundation merge shared by local `main` and cached `origin/main`. Exploration documentation is local and unstaged.

## 13. Last updated date

2026-12-19 (America/Los_Angeles).
