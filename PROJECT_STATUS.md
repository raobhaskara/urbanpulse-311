# UrbanPulse 311 project status

**Phase 3.8 — Offline review complete. Live backfill worker peak memory remains unmeasured.** The owner reports mentor acceptance of Phases 2A and 2B. The mentor accepted the [source exploration](docs/source-analysis.md) per the project owner. The incremental extraction contract remains provisional pending validation across publications.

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

- **Bounded daily extraction.** Added composite-cursor reads, preflight and final checks, retry metrics and a cooperative deadline. Automated tests use mock HTTP. Section 8 also records live trials.

- **Parquet IO manager.** Synthetic round trips and publication failure tests passed in temporary directories.

- **Bronze registration.** Verified the profile dependency, daily lock lifecycle, metadata and Parquet publication through in-process Dagster runs with simulated HTTP.

- **Live Bronze trial.** Both December 11, 2026 extractions succeeded. See [trial evidence](docs/bronze-ingestion.md#phase-2b5-live-trial-on-december-20-2026).

- **Final local review.** Corrected two display labels, expanded runtime exclusions and verified [lineage](docs/bronze-ingestion.md#reading-the-six-lineage-columns) in the existing file.

- **Phase 3.1.** Added and tested the [daily partition calendar](docs/partitions-backfills.md) independently of asset registration.

- **Phase 3.2.** Attached the calendar to Bronze and verified independent daily runs. The unpartitioned profile remains upstream.

- **Phase 3.3.** Verified native output partition validation and mapped upstream reads. Existing daily paths are preserved.

- **Phase 3.4.** Added [observation metadata](docs/partitions-backfills.md#phase-34-observation-metadata), a versioned source digest and a date-specific exception for verified empty days.

- **Phase 3.5.** Configured the [backfill policy and API pool](docs/partitions-backfills.md#phase-35-backfill-policy-and-concurrency). Verified recovery of one failed synthetic day without changing six neighboring files.

- **Phase 3.6.** Verified the [single live partition](docs/partitions-backfills.md#phase-36-single-live-partition) and preserved the previous unpartitioned file outside Git.

- **Phase 3.7.** [Native backfill results](docs/partitions-backfills.md#phase-37-native-seven-day-backfill) cover December 11-17, 2026. Seven daily files reconciled with 76,388 distinct requests.

**Phase 3.8** reviewed [20 acceptance criteria](docs/phase-3-review.md). Nineteen met, one partially measured. External review is pending.

## 4. Current implementation status

Run `.\scripts\start-dagster.ps1` from the repository root to start local development. The launcher sets `DAGSTER_HOME` for the process, copies the template only if missing, initializes the instance, verifies the shared API slot and starts `uv run dg dev`. It restores prior environment settings on exit.

The YAML component in `defs/nyc311_source/defs.yaml` registers two assets. The unpartitioned profile checks API availability, schema, key configuration and publication freshness. Bronze can run independently. When both run together, the profile executes first.

Bronze uses one completed New York day per run and rejects the old `source_date` setting. The shared Socrata resource handles HTTP retries and bounded extraction. The IO manager validates lineage, publishes daily Snappy Parquet with observation metadata and reads the mapped upstream partition. Empty results require date-specific approval and cannot replace nonempty data.

The single-day trial and seven-day backfill succeeded on the persistent SQLite instance. Both assets share one `nyc311_api` execution slot. Live backfill worker peak memory remains unknown.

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
├── docs/{source-analysis.md,bronze-ingestion.md,partitions-backfills.md,phase-3-review.md}
├── pyproject.toml
├── scripts/{initialize_instance.py,start-dagster.ps1}
├── src/urbanpulse_311/
│   ├── __init__.py
│   ├── definitions.py
│   ├── partitions.py
│   ├── assets/{__init__.py,source_profile.py,bronze_requests.py}
│   ├── components/{__init__.py,socrata_profile_component.py}
│   ├── contracts/{__init__.py,nyc311.py,bronze.py,nyc311_schema.json,observation.py}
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
│   ├── test_observation.py
│   ├── test_pagination.py
│   ├── test_partition_recovery.py
│   ├── test_partitions.py
│   ├── test_parquet_io_manager.py
│   ├── test_socrata_resource.py
│   └── test_source_profile.py
└── uv.lock
```

## 6. Architecture and technology decisions

**Implemented**

- One Dagster OSS project at the repository root. Hatchling builds the Python package from `src/`. Python is restricted to 3.12.x. uv manages the environment and lockfile.
- The CLI and webserver belong to the development dependency group. Dagster, HTTPX and PyArrow are direct runtime dependencies. pytest is in the development group.
- The launcher uses `$HOME\urbanpulse_runtime\dagster_home` outside the OneDrive repository. The empty YAML mapping selects Dagster defaults. SQLite stores run records, event history and automation state. Git excludes local runtime state, common credential files, logs, databases and downloaded datasets. Keep runtime data outside Git and OneDrive. Small synthetic fixtures belong under `tests/fixtures/`.

- `BronzeParquetIOManager` uses a local daily lock, full readback and atomic replacement. `URBANPULSE_DATA_ROOT` defaults to `$HOME/urbanpulse_runtime/data`. See [storage and recovery](docs/bronze-ingestion.md#publication-and-recovery).

**Planned** — DuckDB for analytical data, dbt Core for transformations, PostgreSQL in a later phase, and GitHub Actions for CI. None has a project implementation yet.

- The Bronze `DailyPartitionsDefinition` starts on 2020-01-01 and exposes completed `America/New_York` days at the next local midnight. The source timezone remains an assumption.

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

**Phase 3.8 (2026-12-20 Pacific).** Offline lock check passed. All 148 tests passed in 119.81 seconds. `dg check toml`, `dg check yaml`, `dg check defs` and `dg list defs --json` succeeded. Dagster warns that `backfill_policy` is beta. Rechecked seven Parquet outputs against local event history and verified two recovery copies without new API calls.

**Phase 3.7 (2026-12-20 Pacific).** Native GraphQL backfill `lfttltau` completed successfully in 154.811 seconds. Seven runs, 80 pages, 108 HTTP attempts and zero retries. Verified partition history, counts, unique keys, windows, digests, file lineage, 2,436,025 total bytes and no residual locks. December 11 and 12 matched the preserved source content. Arrow readback sizes ranged from 3.573 to 4.451 MiB. The live sampler missed worker peaks. Isolated local readback processes peaked at 143.00-144.80 MiB.

**Phase 3.6 (2026-12-20 Pacific).** `dg launch --assets nyc311_bronze_requests --partition 2026-12-11` succeeded in run `864576f6-9e41-4d56-a600-35dbca4ccefa`. Verified the persistent partition index, UI API, 28 event metadata entries, Parquet observation and ordered source values. All 11,212 unique records matched the backup across two publication markers. 12 pages, 16 HTTP attempts, no retries. Extraction took 4.875 seconds, run 12.233 seconds. Sampled worker peak 167.48 MiB. File size 374,039 bytes. No backfill launched.

**Phase 3.5 (2026-12-20).** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 148 tests in 112.92 seconds. Offline `dg check defs` and `dg list defs --json` validated two assets and two resources. The launcher passed PowerShell syntax validation. The initializer verified the existing SQLite instance after `dagster instance concurrency set nyc311_api 1`. Two client claims demonstrated contention and release. `dagster instance concurrency get nyc311_api` reported 0 of 1 occupied. In temporary SQLite, the profile waited before making mocked requests. Seven synthetic daily runs for December 11-17, 2024 plus one targeted recovery preserved six neighboring file hashes. No live extraction, daemon backfill or production Parquet writes.

**Phase 3.4 (2026-12-20).** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 145 tests in 68.37 seconds. Tests covered source digest reproducibility, changes in source values and lineage, damaged metadata, approved and rejected empty observations, stable counts and preservation of prior nonempty files. Offline `dg check defs` and `dg list defs --json` validated the two assets and two resources. Read-only inspection of the December 11 legacy file reproduced the Phase 2B digest across 11,212 rows. At that time the file lacked observation metadata. Phase 3.6 replaced it after backup. No live API calls or production writes.

**Phase 3.3 (2026-12-20).** `uv run --locked --offline pytest tests/test_parquet_io_manager.py -q --tb=short --show-capture=no` passed 19 cases. The full offline suite passed 128 tests in 63.09 seconds. A test-only December 12 downstream partition read December 11 data without rematerializing Bronze. Wrong-day writes preserved the prior file. Invalid, missing and multiple dates failed. Offline `dg check defs` and `dg list defs --json` confirmed two assets and two resources. No live requests, production writes or backfills.

**Phase 3.2 (2026-12-20).** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 119 tests in 60.88 seconds. Offline `dg check defs` and `dg list defs --json` verified loadability and the profile dependency. Mocked integration runs covered leap-day bounds, event partition keys, independent and combined execution, missing and pre-calendar keys, multiple days, obsolete date configuration and failure cleanup. No live runs or backfills.

**Phase 3.1 (2026-12-20).** `uv run --locked --offline pytest tests/test_partitions.py -q --tb=short` passed 11 calendar cases. `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 114 tests in 58.76 seconds. `uv run --offline --no-sync dg check defs` validated component YAML and loaded definitions. Fixed UTC instants verified winter and summer availability, leap day, year rollover and 23/25-hour local days. No live extraction or backfill.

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

- Dagster 1.13.35 flags the explicit asset `backfill_policy` parameter as beta. Recheck the one-day policy on upgrade. Pool enforcement depends on using the configured instance.

- Full Parquet verification requires another decoded table. Hard stops may leave locks or temporary files. File replacement and Dagster event recording are separate. Check run lineage after interruptions.
- The cooperative deadline can reject late results but cannot interrupt all blocking operations. Matching counts and publication markers cannot guarantee a consistent snapshot. The 128 MiB Arrow guard excludes Python objects and temporary allocations.
- The profile measures publication recency only when run. Inspect the latest run as well as the last successful materialization. Neither proves complete arrival of recent requests. No automated freshness monitoring is configured.

- The first SQLite startup encountered conflicting migration revisions during concurrent initialization. The launcher now initializes storage before services start. The earlier failed instance and empty temporary instance were retained outside the repository.
- Windows reported disabled stdout/stderr compute log capture. Structured events persisted. Earlier shell shutdown also left child processes listening on port 3000 until explicitly stopped. See [Windows troubleshooting](README.md#windows-troubleshooting) for diagnostics. The suggested `PYTHONLEGACYWINDOWSSTDIO` workaround remains unverified.
- Direct `uv run dg dev` without a configured home can create temporary storage. Later template edits require explicit reconciliation with the active instance file.

## 10. Pending tasks

- Compare successive publications for field changes, timestamps and deletions. Confirm the source timezone.
- Add repeatable tests for startup and persistence. Investigate Windows compute log capture and clean shutdown.
- Investigate 37 closures before creation across the seven days without rewriting Bronze values. Improve live worker memory sampling before future benchmarks.

## 11. Recommended next steps

1. Obtain separate approval before pushing the Phase 3 branch.
2. Keep incremental extraction provisional pending cross-publication validation.

## 12. Git branch and latest commit

- `feature/nyc311-partitions-backfills` branches from `75f2d38`, the [Phase 2B PR #4](https://github.com/raobhaskara/urbanpulse-311/pull/4) merge. The Phase 3 documentation commit completes the local series. See `git log -3 --oneline` for commit IDs.

## 13. Last updated date

2026-12-20 (America/Los_Angeles).
