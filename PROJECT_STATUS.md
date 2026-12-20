# UrbanPulse 311 project status

**Phase 2B.6 — Local Bronze review complete. Staging and commits approved.** The owner reports mentor acceptance of Phase 2A. The mentor accepted the [source exploration](docs/source-analysis.md) per the project owner. The incremental extraction contract remains provisional pending validation across publications.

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
| HTTPX | 0.29.0 |
| PyArrow | 26.0.1 |
| pytest | 9.2.0 |
| urbanpulse_311 | 0.1.0 |

## 3. Completed milestones

- **Project scaffold.** The installable package, Python pin, build settings and lockfile are present. The configuration and definitions checks passed.
- **Local development server.** Earlier startup checks confirmed that the UI API returned a loaded `urbanpulse-311` code location.
- **Persistent local instance.** The earlier restart test recovered the same successful run and event count. See section 8 for evidence and scope.
- **Foundation merge.** PR #1 merged into main at d059714.
- **Source profiling.** Public API reads covered the schema, key, daily volumes, pagination and modification timestamps. See section 8.

- **API resource.** Implemented execution-scoped HTTPX reads and mock-transport tests. The resource is registered under `socrata`.
- **Profile logic.** Implemented and tested the nine-column contract, key configuration, publication age policy and single-row probe.
- **Component registration.** `SocrataProfileComponent` binds the existing asset to its resource. The CLI inventory and offline smoke test verified the binding.
- **Live profile.** Verified one successful materialization in the persistent instance. See section 8.
- **Final review.** Documented [publication freshness](README.md#interpret-publication-freshness), checked the working tree and repeated offline validation.

- **Bronze contract.** Validated synthetic pages against the versioned Arrow schema. See the [contract guide](docs/bronze-ingestion.md).

- **Bounded daily extraction.** Added composite-cursor reads, preflight and final checks, retry metrics and a cooperative deadline. Validation uses mock HTTP only.

- **Parquet IO manager.** Synthetic round trips and publication failure tests passed in temporary directories.

- **Bronze registration.** Verified the profile dependency, daily lock lifecycle, metadata and Parquet publication through in-process Dagster runs with simulated HTTP.

- **Live Bronze trial.** Both December 11, 2026 extractions succeeded. See [trial evidence](docs/bronze-ingestion.md#phase-2b5-live-trial-on-december-20-2026).

- **Final local review.** Corrected two display labels, expanded runtime exclusions and verified [lineage](docs/bronze-ingestion.md#reading-the-six-lineage-columns) in the existing file.

## 4. Current implementation status

Run `.\scripts\start-dagster.ps1` from the repository root to start local development. The launcher sets `DAGSTER_HOME` for the process, copies the template only if missing, initializes the instance and starts `uv run dg dev`. It restores prior environment settings on exit.

The Python entry point uses `@definitions` and `load_from_defs_folder`. The loader discovers `defs/nyc311_source/defs.yaml` and invokes the component's `build_defs()`. `SocrataResource` supports metadata and small samples with optional authentication and bounded retries. The `nyc311_source_profile` asset uses the resource and returns typed metadata in group `source_monitoring`. Both are registered. The local UI API confirmed run success and the materialization. The tests use synthetic responses. The standalone Bronze module checks metadata drift and converts synthetic pages to Arrow batches. The daily extractor uses the same resource and assembles validated batches in memory. The registered Bronze asset requires the profile in the same run. Its IO manager writes and loads daily Snappy Parquet files. One live source day was verified across two runs. Backfills and transformations remain planned.

## 5. Current repository structure

Local working tree, excluding Git internals, caches and the ignored virtual environment.

```text
urbanpulse-311/
├── .env.example
├── .gitignore
├── .python-version
├── AGENTS.md
├── LICENSE
├── PROJECT_STATUS.md
├── README.md
├── config/dagster.yaml
├── docs/{source-analysis.md,bronze-ingestion.md}
├── pyproject.toml
├── scripts/start-dagster.ps1
├── src/urbanpulse_311/
│   ├── __init__.py
│   ├── definitions.py
│   ├── assets/{__init__.py,source_profile.py,bronze_requests.py}
│   ├── components/{__init__.py,socrata_profile_component.py}
│   ├── contracts/{__init__.py,nyc311.py,bronze.py,nyc311_schema.json}
│   ├── extraction/{__init__.py,nyc311.py}
│   ├── io_managers/{__init__.py,parquet.py}
│   ├── resources/{__init__.py,socrata.py}
│   └── defs/
│       ├── __init__.py
│       └── nyc311_source/defs.yaml
├── tests/
│   ├── __init__.py
│   ├── conftest.py
│   ├── fixtures/{socrata_metadata.json,socrata_sample.json,bronze_pages.json}
│   ├── test_bronze_asset.py
│   ├── test_bronze_contract.py
│   ├── test_definitions.py
│   ├── test_pagination.py
│   ├── test_parquet_io_manager.py
│   ├── test_socrata_resource.py
│   └── test_source_profile.py
└── uv.lock
```

## 6. Architecture and technology decisions

**Implemented**

- One Dagster OSS project at the repository root. Hatchling builds the Python package from `src/`. Python is restricted to 3.12.x. uv manages the environment and lockfile.
- The CLI and webserver belong to the development dependency group. Dagster, HTTPX and PyArrow are direct runtime dependencies. pytest is in the development group.
- The launcher uses `$HOME\urbanpulse_runtime\dagster_home` outside the OneDrive repository. The empty YAML mapping selects Dagster defaults. SQLite stores run records, event history and automation state. Git excludes local runtime state, common credential files, logs, databases and downloaded datasets. Keep downloads under data/ or datasets/ and small test fixtures under tests/fixtures/.

- `BronzeParquetIOManager` uses a local daily lock, full readback and atomic replacement. `URBANPULSE_DATA_ROOT` defaults to `$HOME/urbanpulse_runtime/data`. See [storage and recovery](docs/bronze-ingestion.md#publication-and-recovery).

**Planned** — DuckDB for analytical data, dbt Core for transformations, PostgreSQL in a later phase, and GitHub Actions for CI. None has a project implementation yet.

## 7. Implemented Dagster assets, jobs, schedules, sensors and resources

| Registered type | Count |
| --- | ---: |
| Assets | 2 |
| Asset checks | 0 |
| Jobs | 0 |
| Schedules | 0 |
| Sensors | 0 |
| Resources | 2 |

`nyc311_bronze_requests` in `bronze` depends on `nyc311_source_profile`. Both use `socrata`. Bronze writes through `bronze_parquet`. The historical `urbanpulse_persistence_check` job ran outside the project. It remains separate from the registered profile.

## 8. Testing and validation results

**Phase 2B.6 (2026-12-20).** `uv lock --check --offline` resolved 109 packages. `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 103 tests in 66.84 seconds. Offline `dg check toml`, `dg check yaml`, `dg check defs` and `dg list defs --json` confirmed configuration and the inventory in section 7. The existing 11,212-row Parquet file had one distinct non-null value in each of six lineage columns. No new extraction. Git dry-run listed 25 candidates. No tracked exclusions or common credential signatures were found in the review.

**Phase 2B.5 (2026-12-20).** Two live `dg launch` runs, `0027290a-d2cf-4c71-afe7-398d591eaeda` and `c45ecef4-0bdd-48c1-8d56-d0539274b7bb`, each yielded 11,212 unique requests in 12 pages. Verified one 372,886-byte Snappy file with updated run lineage, matching ordered source digests, bounds, timestamps, schema and no residual lock or temporary files. The local UI API listed 21 metadata entries per run. Bronze took 7.063 and 6.266 seconds with zero retries. The second profile recovered from one connection timeout. Both runs observed the same publication.

**Phase 2B.4 (2026-12-20).** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 102 tests in 59.00 seconds. Five in-process graph tests exercised success, failed profile, missing profile, empty window and simulated sharing violation. An initial failed-write test exposed a lingering lock. Moving cleanup to IO manager teardown fixed it. Offline `dg check defs` passed and `dg list defs --json` confirmed section 7 and the dependency edge. No live Bronze reads or production writes.

**Phase 2B.3 (2026-12-20).** `uv run --locked --offline pytest -q --tb=short` passed 97 tests in 53.45 seconds, including 10 IO manager tests. Synthetic temporary-file tests covered Snappy, round trips, reruns, competing writers, stale locks, invalid inputs, failed writes, verification, replacement and metadata failures. `uv run --offline --no-sync dg check defs` validated YAML and loaded the existing definitions. No live extraction or production output.

**Phase 2B.2 (2026-12-20).** `uv run --locked --offline pytest -q --tb=short` passed 87 tests in 48.11 seconds, including 23 pagination and extraction cases. `uv run --offline --no-sync dg check defs` validated component YAML and loaded all definitions. Tests used mock HTTP, including tied creation times, repeated pages, count and publication changes, retry logging and deadline expiry. No NYC records downloaded or Parquet files written.

**Phase 2B.1 (2026-12-20).** `uv lock --check --offline` resolved 109 packages. `uv run --locked --offline pytest -q --tb=short` passed 64 tests in 44.34 seconds, including 12 Bronze cases. `uv run --offline --no-sync dg check defs` validated component YAML and loaded all definitions. No live reads or Parquet writes.

**Phase 2A.5 (2026-12-20).** `uv lock --check --offline` resolved 108 packages. `uv run --locked --offline pytest -q` passed 52 tests in 41.11 seconds. Offline `dg check toml`, `dg check yaml` and `dg check defs` passed. `dg list defs --json` confirmed one executable asset and one resource. No tracked exclusions or common credential signatures were found in the working-tree review. No new live run was requested.

**Phase 2A.4 (2026-12-20).** With the persistent home selected, `uv run --locked dg launch --assets nyc311_source_profile` succeeded. The UI API linked run `00f07a7d-3af3-47a9-9fa9-2fc40f5b4a54` to the asset. SQLite contained 16 events and 15 profile metadata fields. At 18:45 UTC the publication age was 16.20 hours (HEALTHY). All nine required fields passed among 44 business columns. The configured key resolved to `unique_key`. The probe validated one row including `:updated_at`. No sampled row was included in the materialization, and the run storage directory contained only empty compute log files. The run did not measure full-table uniqueness, completeness or HTTP attempt counts.

**Phase 2A.3 (2026-12-20).** `uv run --locked pytest -q` passed 52 cases. The new test calls the project entry point with the token absent and network guards enabled, validates loadability and checks the single executable asset, group and resource binding. `dg check toml`, `dg check yaml` and `dg check defs` passed. `dg list defs --json` confirmed the inventory in section 7. No live API call or materialization was performed.

**Phase 2A.2 (2026-12-20).** `uv run --locked pytest -q` passed 51 offline tests (24 resource and 27 contract/asset cases). `dg check defs` passed and `dg list defs --json` returned six empty lists as expected before registration. No live probe or UI materialization was performed. The default 36-hour warning and 48-hour failure thresholds are project policy, not publisher guarantees.

**Phase 2A.1 (2026-12-19).** `uv run --locked pytest -q` passed 24 offline cases. The offline lock check resolved 108 packages. `dg check toml` and `dg check defs` passed. `dg list defs --json` confirmed zero registered resources and assets. No live API test or materialization was attempted.

**Source checks (2026-12-19 Pacific).** 23,545,271 rows and equally many distinct text keys. December 11–17 yielded 76,388 requests. Offset and cursor page two matched. All rows had Socrata update timestamps, but 111,361 shared one value. Historical requests showed recent changes. The [query log](docs/source-analysis.md) describes the limits of this evidence.

**Closure follow-up (2026-12-19 Pacific).** The update cursor matched offset pagination inside a 111,361-row timestamp group. In the September 11–17 creation cohort, 81 closed requests showed an agency action more than 30 days after closure. Existing keys were rechecked within one publication only. The cause of individual updates and reopening behavior remain unverified.

**Rechecked on 2026-12-19** using the installed environment without synchronizing dependencies.

| Command | Result |
| --- | --- |
| `uv run --no-sync dg check toml` | Passed project TOML validation |
| `uv run --no-sync dg check defs` | Component YAML validation and definition loading passed |
| `uv run --no-sync dg list defs --json` | Returned six empty lists before registration |

**Follow-up checks (2026-12-19).** The offline lockfile check, Dagster configuration and definition checks passed again. All six definition lists were empty. `git check-ignore -v example.p8` matched the new rule and `git ls-files -ci --exclude-standard` returned no tracked exclusions.

**Foundation review (2026-12-19).** Reviewed the 12 candidate files. The offline lockfile check passed for 105 packages. Corrected the branch in section 12 and removed trailing blank lines from `pyproject.toml`.

**Git hygiene review (2026-12-19).** All 25 exclusion and 11 tracking eligibility probes passed. Git reported no ignored files in the index. The dry run listed 12 intended changes. A limited pattern check found no common credential signatures in the 14 tracked or eligible files.

**Earlier local restart test on 2026-12-19.** Run `f44267b3-0ede-448d-a357-67b7e0a14331` retained status `SUCCESS` and 10 events across restart. The code location reloaded. SQLite `PRAGMA quick_check` returned `ok` for the run, event index, run-specific event and schedule databases.

The restart test was manual. This review did not repeat it or establish current server uptime. Schedule and sensor state transitions remain untested.

## 9. Known issues and technical debt

- Full Parquet verification requires another decoded table. Hard stops may leave locks or temporary files. File replacement and Dagster event recording are separate. Check run lineage after interruptions.
- The cooperative deadline can reject late results but cannot interrupt all blocking operations. Matching counts and publication markers cannot guarantee a consistent snapshot. The 128 MiB Arrow guard excludes Python objects and temporary allocations.
- The profile measures publication recency only when run. Inspect the latest run as well as the last successful materialization. Neither proves complete arrival of recent requests. No automated freshness monitoring is configured.

- The first SQLite startup encountered conflicting migration revisions during concurrent initialization. The launcher now initializes storage before services start. The earlier failed instance and empty temporary instance were retained outside the repository.
- Windows reported disabled stdout/stderr compute log capture. Structured events persisted. Earlier shell shutdown also left child processes listening on port 3000 until explicitly stopped. See [Windows troubleshooting](README.md#windows-troubleshooting) for diagnostics. The suggested `PYTHONLEGACYWINDOWSSTDIO` workaround remains unverified.
- Direct `uv run dg dev` without a configured home can create temporary storage. Later template edits require explicit reconciliation with the active instance file.

## 10. Pending tasks

- Compare successive publications for field changes, timestamps and deletions. Confirm the source timezone.
- Add repeatable tests for startup and persistence. Investigate Windows compute log capture and clean shutdown.
- Investigate six closures before creation without rewriting Bronze values.

## 11. Recommended next steps

1. Obtain separate approval before pushing the feature branch, opening a pull request or merging.
2. Keep incremental extraction provisional pending cross-publication validation.

## 12. Git branch and latest commit

- `feature/nyc311-bronze-ingestion` starts at `6d63624`, the [PR #3](https://github.com/raobhaskara/urbanpulse-311/pull/3) merge of Phase 2A. Local implementation commits are `6bd5b25` (contract), `4127a9b` (extraction) and `74095d6` (asset and storage). This status snapshot accompanies the fourth commit, `docs(bronze): document architecture and live ingestion validation`. No push has been performed.

## 13. Last updated date

2026-12-20 (America/Los_Angeles).
