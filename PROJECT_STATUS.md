# UrbanPulse 311 project status

**Phase 11.5.8 — Demonstration video, December 26, 2026.** The [README](README.md), [architecture and agent diagrams](docs/architecture.md), [release notes](CHANGELOG.md) and [deferred scope](docs/deferred-features.md) describe [v1.0.0](https://github.com/raobhaskara/urbanpulse-311/releases/tag/v1.0.0). The public release links to the [YouTube walkthrough](https://youtu.be/IN-7bvvhaZc). Functional scope remains frozen.

**Phase 10.4.5 — Streamlit integration, December 26, 2026.** One [AI Assistant](docs/streamlit-dashboard.md#ai-assistant) conversation supports Gold analytics, pipeline health and failure investigation. Technical details reveal saved evidence without another model request. The selected offline suites passed 145 tests in 74 seconds with one existing Dagster backfill_policy beta warning. The owner subsequently demonstrated a failed-run investigation in Streamlit.

**Phase 10.4.4 — Dynamic tool selection, December 26, 2026.** The owner verified live terminal failure discovery and diagnosis for the same December 22 Bronze run. The diagnostic indicated a missing starting point. The selected offline suites passed 144 tests.

**Phase 10.4.3 — Processing freshness, December 26, 2026.** The owner’s live report at 17:30 UTC showed Bronze publication, Silver and all five Gold models fresh within 48 hours. Silver followed Bronze and each Gold model followed Silver. Source completeness remains unknown.

**Phase 10.4.2.1 — Sanitized exceptions, December 26, 2026.** The owner verified CONFIGURATION_ERROR for the December 22 Bronze failure. The recorded symptom was a missing initial incremental starting point. Why that configuration was missing remains unknown. The focused suites passed 39 offline tests.

**Phase 10.4.2 — Failure investigation, December 26, 2026.** [Standalone diagnostics](docs/ai-reliability-agent.md) list recent failures and verify individual failed runs. The focused suites from 10.4.1 plus tests/test_failure_monitor.py passed 124 offline cases. The owner verified a December 22 incremental Bronze step failure in run 78eef09d-5f61-491f-81dd-20e98c1cca29. The cause remains unconfirmed. Chat registration remains pending.

**Phase 10.4.1 — Recent Dagster runs, December 26, 2026.** The standalone tool shares read-only GraphQL access with the dashboard. The agent, dashboard, runtime configuration and monitoring suites passed 106 offline tests in 72.20 seconds including local GraphQL schema validation. The owner reported four successful incremental runs from a live filtered query.

**Phase 10.3.5 — Assistant interface, December 26, 2026.** [Developer mode](docs/streamlit-dashboard.md#ai-assistant) hides technical details by default. Business Analytics suggestions prefill an editable prompt. Pipeline Health and Data Quality are browsable previews. Small borough comparisons include a chart. The focused offline agent and dashboard suites passed 90 tests in 42.34 seconds, including prompt editing, no request on selection, toggling details, chart rendering and chat reset. No paid calls. Browser review pending.

**Phase 10.3.4 — Conversational memory, December 26, 2026.** The [AI Assistant](docs/streamlit-dashboard.md#ai-assistant) keeps session history and sends bounded excerpts from three recent non-error turns. The focused dashboard and agent suites passed 89 tests in 40.75 seconds, including context limits, prior details, New chat and fresh SQL against temporary November and December data. Model responses were mocked. Live follow-up interpretation remains unverified.

**Phase 10.3.3 — Execution details, December 26, 2026.** The [AI Assistant](docs/streamlit-dashboard.md#ai-assistant) displays results, coverage, completed tools, SQL, provider, model, elapsed time and token counts from the saved exchange. The focused agent and dashboard suites passed 86 tests in 41.21 seconds. Streamlit AppTest covered a single row, an empty result, rejected SQL, unavailable metrics and reruns with mocked inference. No billable API calls. Browser review remains pending.

**Phase 10.3.2 — AI Assistant, December 25, 2026.** [Local startup](docs/streamlit-dashboard.md#ai-assistant) uses `uv run --locked --group ai streamlit run dashboard/app.py`. The fourth page offers three suggestions, typed questions, a spinner and the latest exchange. The focused offline agent and dashboard suites (`tests/test_local_agent.py`, `tests/test_agent_*.py`, `tests/test_dashboard*.py`) passed 75 tests in 35.30 seconds including mocked submission, rerun, clearing, missing credentials and optional dependencies. Live browser validation remains pending. No paid requests or service launches.

**Phase 10.3.1 — Shared analytics results, December 25, 2026.** [run_analytics](docs/ai-reliability-agent.md) returns a typed answer, clarification or error with available query results and usage. The CLI renders the completed trace. The focused command below passed 61 offline tests in 8.01 seconds including JSON round trips, isolated calls and failed answers. No live API call or dashboard change in this step.

**Phase 10.2.5 — Natural language analytics, December 25, 2026.** The [analytics CLI](docs/ai-reliability-agent.md) enforces sequential catalog lookup and restricted SQL, displays results and reports model usage. Offline validation with mocked OpenAI and temporary DuckDB passed 57 tests in 7.54 seconds via `uv run --no-sync --offline python -B -m pytest -q tests/test_local_agent.py tests/test_agent_metadata.py tests/test_agent_sql.py tests/test_agent_analytics.py`. Synthetic December rows summed to 17 across two dates. The owner subsequently demonstrated a live query returning December 1, 2026 with 12,487 requests among loaded dates (5.49 seconds, 2,880 tokens).

**Phase 10.2.4 — OpenAI provider, December 25, 2026.** [PowerShell setup](docs/ai-reliability-agent.md) selects OpenAI explicitly for the question or Gold metadata CLI. Ollama remains the default. `uv sync --locked --group ai` installed OpenAI 3.76.1. `uv lock --check --offline` resolved 176 packages. `uv run --no-sync --offline python -B -m pytest -q tests/test_agent_metadata.py tests/test_local_agent.py tests/test_agent_sql.py` passed 50 offline tests in 7.24 seconds, including CLI environment loading. The owner reported successful OpenAI runs for the tool-free question (2.51 seconds, 200 tokens) and metadata lookup (4.94 seconds, 1,152 tokens). The tool returned five Gold models. The recommendation correctly used SUM(total_requests) by request_date in gold.mart_daily_requests. No request count was queried. The earlier HTTP 400 cause remains unconfirmed.

**Phase 10.2.3 — Manual Gold SQL.** The [standalone SQL tool](docs/ai-reliability-agent.md) supports a restricted, read-only analytical query. Model-generated execution remains pending.

**Phase 10.2.2 — Gold tool calling.** The Gold agent registers a single read-only metadata tool.

**Phase 10.2.1 — Gold metadata.** The direct tool lists approved Gold columns, live types, row grain and curated definitions. It takes no SQL input.

**Phase 10.1 — Strands fundamentals and local Ollama.** The terminal example remains tool-free. Phase 10.4.5 added dashboard integration separately.

**Phase 9 — Docker and CI merged.** [PR #11](https://github.com/raobhaskara/urbanpulse-311/pull/11) merged at `d6d2d04` after [hosted CI](https://github.com/raobhaskara/urbanpulse-311/actions/runs/51825600198) passed with 373 tests. See the [first-run guide](docs/docker-deployment.md#first-run-with-empty-volumes).

**Phase 9.4 — Live Docker demonstration verified.** The [Docker walkthrough](docs/docker-deployment.md#phase-94-live-demonstration) records the sample window, checkpoint and dashboard results.

**Phase 9.1 — Runtime configuration.** The dashboard and backfill CLI share a configurable Dagster GraphQL URL. The dbt profile supports Linux HOME and preserves the Windows default.

**Phase 7.4 — Dagster analytics execution verified.** Phase 7.2 has five models and nine configured dbt tests. The first Dagster build materialized five models and passed nine checks.

**Phase 6 — Data quality and reconciliation.** Five native checks are available in the manual `nyc311_quality_job`. See the [UI walkthrough](docs/data-quality-reconciliation.md).

**Phase 5.6 passed isolated restart drills.** See the [Windows restart checklist](docs/jobs-schedules-sensors.md#windows-restart-checklist). Phase 5.7.3 subsequently restarted the local services with triggers stopped.

**Phase 5.5 concurrency controls passed isolated tests.** Phase 5.7.2 subsequently applied the local queue and pool settings. Review [existing instance setup](docs/jobs-schedules-sensors.md#existing-instance-setup-before-activation) before activation.

**Phase 5.2 registers two UTC schedules, both stopped by default.** See [job boundaries](docs/jobs-schedules-sensors.md#51-explicit-asset-jobs) and [schedule controls](docs/jobs-schedules-sensors.md#52-schedules). **The [Silver catch-up sensor](docs/jobs-schedules-sensors.md#53-silver-catch-up-sensor) and [Phase 5.4 failure monitor](docs/jobs-schedules-sensors.md#54-local-failure-monitoring) both default to stopped.**

**Phase 4.8.8 fixed the force_refresh integrity bypass.** See the [design review](docs/incremental-ingestion-design.md#phase-48-design-review). Observation-history analytics remain proposed. Phase 4.8.3 fixes an exclusive UTC end for each incremental scan. Publication skipping remains opt-in. Silver retains durable conflict reports. All new daily backfills use versioned storage. Incremental scans use a source-driven watermark with a one-hour overlap and a publication check. Silver consumes both paths. The owner deferred verification of genuine business-field changes across live publications to Phase 11.

**Phase 4.7 — Fresh incremental-only main runtime and replay verified. Live historical bootstrap reconciled. December 20 coverage remains provisional. The evidence below includes historical trials from before the development reset.** See the [source exploration](docs/source-analysis.md). The change detection strategy is accepted. Its coverage remains under investigation.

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
| dbt Core | 1.12.8 |
| dbt-duckdb | 1.12.0 |
| dagster-dbt | 0.29.35 |
| Streamlit | 1.69.0 |
| Plotly | 7.3.0 |
| HTTPX | 0.29.0 |
| PyArrow | 26.0.1 |
| pytest | 9.2.0 |
| urbanpulse_311 | 1.0.0 verified in an isolated release environment |
| Strands Agents SDK (optional) | 1.71.0 |
| Ollama Python client (optional) | 0.6.5 |
| Pydantic | 2.14.4 |
| Local Ollama server and model | 0.40.26, qwen3:4b |

The isolated Linux image used Python 3.12.16. Phase 9.3 verified Docker Engine 29.9.3 and Compose 5.7.0 on the host.

## 3. Completed milestones

Phase 10.4 delivered two Gold tools and four Dagster tools in one assistant. The owner demonstrated a live Streamlit diagnosis of the December 22 Bronze failure. The response identified the reported configuration symptom and uncertainty about root cause.

**Phase 10.2.3, December 25, 2026.** The documented December query returned 253,708 loaded requests across 24 dates. A separate fact count matched with dates December 1–24. Neither proves full source coverage. `uv run --no-sync --offline python -B -m pytest -q tests/test_agent_metadata.py tests/test_local_agent.py tests/test_agent_sql.py` passed 39 tests. `uv lock --check --offline` verified 172 packages. No model invoked the SQL tool.

Phase 10.2.1 verified direct metadata discovery against the Windows Gold catalog.

**Phase 10.2.2, December 25, 2026.** `uv run --no-sync --offline --env-file .env python -B -m urbanpulse_311.agent.gold_agent` verified a Qwen3 call with empty arguments, five returned models and a second-turn answer in 151.33 seconds (1,466 input and 405 output tokens). Earlier attempts hit the token limit. The final answer identified the daily mart and date but ambiguously said “count total_requests”. The CLI now displays a separate reminder to sum daily totals. No analytical SQL ran. `uv run --no-sync --offline python -B -m pytest -q tests/test_agent_metadata.py tests/test_local_agent.py` covers successful, missing, skipped and repeated lookups.

Phase 10.1 demonstrated local question answering, validated settings, structured output, timing, token counts and mocked failure handling.

Phase 9.6 reviewed the local changes, documented fresh startup and rechecked the running demonstration and CI image.

Phase 9.5 implemented one read-only CI job for branch pushes and pull requests into main. Local Linux verification passed. No hosted result yet.

Phase 9.4 completed six named jobs, checked all three dashboard pages and verified persistence across container recreation.

Phase 9.3 verified two local services and persistent named volumes without mounting Windows runtime data.

Phase 9.2 built a non-root Linux image with locked dependencies and a fresh dbt manifest.

Phase 8 merged through PR #10. The [local dashboard](docs/streamlit-dashboard.md) covers analytics, pipeline health and data quality.

Phase 6 merged through PR #8. Phase 7.1 added the dbt dependencies and initialized `analytics/` with a project-local DuckDB profile.

Phase 6 proof of concept implemented and validated offline on December 24, 2026.

Phase 5 merged through [PR #7](https://github.com/raobhaskara/urbanpulse-311/pull/7).

Phase 5.6 tested persistence, missed and interrupted ticks, heartbeat expiry, failure cursor replay, pending publication recovery and missing checkpoint detection.

Phase 5.5 added a shared Silver writer queue rule, operation pool and common trigger guard. Historical submissions check both operation slots.

Phase 5.4 added local failure summaries and an offline test using an actual failed Silver run in temporary storage.

Phase 5.3 implemented read-only Silver catch-up discovery with deterministic run keys and no cursor.

Phase 5.2 added configurable source health and incremental schedules with offline tick evaluation. Phase 5.7.3 previewed both schedules and launched the jobs manually. Recurring execution remains disabled.

Phase 5.1 added explicit asset jobs and offline job execution tests after Phase 4 merged through PR #6.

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

**Phase 3.8** reviewed [20 acceptance criteria](docs/phase-3-review.md). Nineteen met, one partially measured.

**Phase 4.1 baseline extension.** [14 additional daily partitions](docs/partitions-backfills.md#phase-41-historical-extension) succeeded. The comparison across newer publications remains pending.

**Phase 4.2.1** added [strict daily manifest validation](src/urbanpulse_311/contracts/manifest.py) and [62 offline cases](tests/test_manifest.py).

**Phase 4.2.2** added the [local observation store](src/urbanpulse_311/storage/observations.py) and [27 storage tests](tests/test_observation_store.py).



**Phase 4.6.** The [Silver asset](src/urbanpulse_311/assets/silver_requests.py) discovers promoted immutable daily snapshots and SQLite-committed incremental batches. The [DuckDB consumer](src/urbanpulse_311/storage/silver.py) also handles synthetic incremental batches. The initial live load inserted 990,804 distinct requests.

**Historical bootstrap.** The [backfill launcher](src/urbanpulse_311/backfill.py) defaults to 90 completed New York days and supports a complete historical month. See the [operating guide](docs/partitions-backfills.md#initial-90-days-and-later-months).

## 4. Current implementation status

Version 1.0 functionality is frozen. Phase 10.5 limits local SQL results to 1,000 rows after aggregation and ordering. Streamlit retains ten exchanges. Model context uses excerpts from at most three prior answers or clarifications. Results above 100 rows or 12,000 serialized characters send only summary metadata. The CI runner installs the locked AI group and verifies provider imports before testing.

Phase 6 checks the latest committed incremental Parquet row count, Silver uniqueness, required values, closure chronology and eligible observation receipts. Checks are read-only and non-blocking. Existing jobs retain their previous execution plans.

The local failure sensor records a sanitized category, run identity, available execution metadata and recovery guidance when invoked. It never requests a retry. Live daemon delivery remains unverified.

The stopped sensor compares promoted daily pointers and committed incremental UUIDs and digests with DuckDB receipts. It requests one recovery job when work is pending and guards permit. Check maintenance, pending Bronze intent, open conflicts and the latest recovery job before manual repair. No live automation has been approved.

[Schedules](src/urbanpulse_311/schedules.py) target incremental sync every two hours and source health every six hours. The incremental schedule skips for maintenance and visible active or queued writer runs. Both writer triggers check active backfills between runs and the shared writer tag. Near-simultaneous requests can still queue together. The instance template limits tagged writers to one active run. Keep triggers stopped pending live configuration and daemon validation.

The component now registers [manual jobs](src/urbanpulse_311/jobs.py). Source health runs independently. Incremental runs Bronze then Silver. Historical runs one Bronze partition. Silver recovery processes eligible observations without HTTP. Empty Bronze on a fresh installation leaves Silver with no eligible input and the combined job fails.

All daily runs use the [verified observation store](docs/immutable-bronze.md). Silver discovers promoted dates automatically.

The combined launcher selects immutable Bronze for the requested dates and one downstream Silver run. It does not alter an incremental watermark. The [accepted decision](docs/incremental-ingestion-design.md#accepted-change-detection-decision) uses `:updated_at` for candidates, text `unique_key` for identity and business-field hashes for changes. The source-driven SQLite checkpoint is implemented and tested offline. Phase 4.4 implements incremental extraction with mocked API responses. The [Phase 4.5 publisher](docs/incremental-ingestion-design.md#45-dagster-boundary) verifies the immutable observation before committing SQLite progress. New streams default to midnight UTC 14 days before launch. Committed streams retain their original floor.

Run `.\scripts\start-dagster.ps1` from the repository root to start local development. The launcher sets `DAGSTER_HOME` for the process, copies the template only if missing, initializes the instance, verifies one slot each for the API and Silver, checks the writer queue rule and starts `uv run dg dev`. It restores prior environment settings on exit.

The YAML component in `defs/nyc311_source/defs.yaml` registers four assets. The unpartitioned profile checks API availability, schema, key configuration and publication freshness. Bronze can run independently. When both run together, the profile executes first.

Daily Bronze uses one completed New York day per run and rejects the old `source_date` setting. The shared Socrata resource handles HTTP retries and bounded extraction. The IO manager validates lineage, publishes daily Snappy Parquet with observation metadata and reads the mapped upstream partition. Empty results require date-specific approval and cannot replace nonempty data.

The single-day trial and seven-day backfill succeeded on the persistent SQLite instance. The three API assets share one `nyc311_api` execution slot. Live backfill worker peak memory remains unknown.

## 5. Current repository structure

Local working tree, excluding Git internals, caches and the ignored virtual environment.

```text
urbanpulse-311/
├── .env.example
├── .gitignore
├── .github/workflows/ci.yml
├── .python-version
├── AGENTS.md
├── LICENSE
├── Dockerfile
├── compose.yaml
├── .dockerignore
├── PROJECT_STATUS.md
├── README.md
├── config/dagster.yaml
├── .streamlit/config.toml
├── dashboard/{app.py,queries.py,dagster_api.py,views/}
├── analytics/{dbt_project.yml,profiles.yml,models/}
├── docs/docker-deployment.md
├── docs/ai-reliability-agent.md
├── docs/{streamlit-dashboard.md,dbt-analytics.md,source-analysis.md,bronze-ingestion.md,partitions-backfills.md,phase-3-review.md,incremental-ingestion-design.md,immutable-bronze.md,jobs-schedules-sensors.md,data-quality-reconciliation.md}
├── pyproject.toml
├── scripts/{initialize_instance.py,start-dagster.ps1}
├── src/urbanpulse_311/
│   ├── __init__.py
│   ├── definitions.py
│   ├── checks.py
│   ├── jobs.py
│   ├── schedules.py
│   ├── sensors.py
│   ├── failure_monitor.py
│   ├── concurrency.py
│   ├── partitions.py
│   ├── backfill.py
│   ├── runtime.py
│   ├── agent/{__init__.py,__main__.py,config.py,local_agent.py}
│   ├── agent/tools/{__init__.py,metadata.py}
│   ├── assets/{__init__.py,dbt_analytics.py,bronze_incremental.py,source_profile.py,bronze_requests.py,silver_requests.py}
│   ├── components/{__init__.py,socrata_profile_component.py}
│   ├── contracts/{__init__.py,nyc311.py,bronze.py,nyc311_schema.json,observation.py,manifest.py}
│   ├── extraction/{__init__.py,incremental.py,nyc311.py}
│   ├── io_managers/{__init__.py,parquet.py}
│   ├── storage/{__init__.py,checkpoints.py,incremental.py,observations.py,silver.py}
│   ├── resources/{__init__.py,socrata.py}
│   └── defs/
│       ├── __init__.py
│       └── nyc311_source/defs.yaml
├── tests/
│   ├── test_runtime_config.py
│   ├── test_local_agent.py
│   ├── test_agent_metadata.py
│   ├── __init__.py
│   ├── conftest.py
│   ├── fixtures/{socrata_metadata.json,socrata_sample.json,bronze_pages.json}
│   ├── test_backfill.py
│   ├── test_bronze_asset.py
│   ├── test_bronze_contract.py
│   ├── test_checkpoints.py
│   ├── test_definitions.py
│   ├── test_incremental.py
│   ├── test_incremental_publication.py
│   ├── test_immutable_io.py
│   ├── test_silver.py
│   ├── test_checks.py
│   ├── test_dashboard.py
│   ├── test_dashboard_business.py
│   ├── test_dashboard_health.py
│   ├── test_dashboard_quality.py
│   ├── test_dbt_analytics.py
│   ├── test_jobs.py
│   ├── test_schedules.py
│   ├── test_sensors.py
│   ├── test_failure_monitor.py
│   ├── test_concurrency.py
│   ├── test_daemon_lifecycle.py
│   ├── test_manifest.py
│   ├── test_observation.py
│   ├── test_observation_store.py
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

- `BronzeParquetIOManager` uses a local daily lock, full readback and atomic pointer publication. `URBANPULSE_DATA_ROOT` defaults to `$HOME/urbanpulse_runtime/data`. See [storage and recovery](docs/bronze-ingestion.md#publication-and-recovery).

- DuckDB 1.5.6 holds Silver current rows and processing receipts in a single transaction per observation. See [Phase 4.6](docs/incremental-ingestion-design.md#46-duckdb-silver-current-state).
- Phase 9 covers Docker and GitHub Actions CI. Public hosting is outside scope. Phase 10 covers the AI reliability agent and Phase 11 covers system documentation and release preparation.

- The Bronze `DailyPartitionsDefinition` starts on 2020-01-01 and exposes completed `America/New_York` days at the next local midnight. The source timezone remains an assumption.

## 7. Implemented Dagster assets, jobs, schedules, sensors and resources

| Registered type | Count |
| --- | ---: |
| Assets | 9 |
| Asset checks | 14 |
| Jobs | 6 |
| Schedules | 2 |
| Sensors | 2 |
| Resources | 3 |

`nyc311_bronze_incremental` is an unpartitioned Bronze asset with profile lineage and the nyc311_api pool. It publishes separate incremental observations. Silver depends on both Bronze assets and applies pending observations in daily then incremental order.

`nyc311_bronze_requests` in `bronze` depends on `nyc311_source_profile`. Both use `socrata`. Bronze writes through `bronze_parquet`. The historical `urbanpulse_persistence_check` job ran outside the project. It remains separate from the registered profile.

## 8. Testing and validation results

**Phase 11 visual verification, December 26, 2026 Pacific.** Six local Streamlit and Dagster views are linked from the [README](README.md). Live OpenAI queries exercised the Gold agency ranking and two-step failure investigation. The December 1–23 dashboard showed 253,158 loaded requests. The local quality view showed nine passes and five unevaluated checks. No pipeline runs were launched for these captures.

**Phase 11 documentation review, December 26, 2026.** Local checks cover relative links, section anchors and Markdown fences. GitHub rendering remains to be inspected. No application code changed.

**Phase 10.5, December 26, 2026.** The [acceptance checklist](docs/v1-acceptance.md) records the commands and pending live checks.

- The locked offline AI import check passed. `uv run --no-sync --offline python -m pytest -q tests --tb=short --show-capture=no` passed 494 tests in 497.66 seconds with 34 Dagster beta and deprecation warnings. The focused run below also covered the additional truncated-summary case added after full-suite collection.

- The focused offline AI and assistant suites passed 93 tests in 30.82 seconds. An earlier focused run hit Streamlit's three-second startup timeout. The optional-dependency test now uses the same 25-second timeout as the rest of the assistant suite.
- `docker compose config --quiet`, `docker build -t urbanpulse-311:acceptance .` and `docker run --rm --network none urbanpulse-311:acceptance` passed. The build generated the dbt manifest. Dagster loaded the definitions. Streamlit AppTest in an isolated container opened the dashboard and verified the missing-AI setup prompt. No runtime mounts, provider calls or ingestion runs were used for these checks.
- Hosted CI passed for [the feature push](https://github.com/raobhaskara/urbanpulse-311/actions/runs/51990096155) and [PR #12](https://github.com/raobhaskara/urbanpulse-311/actions/runs/51996751468), including offline tests and Docker validation. The Version 1.0 functional validation remains pending.

**Phase 10.2.1, December 25, 2026.** After disconnecting DBeaver, `uv run --no-sync --offline --env-file .env python -B -m urbanpulse_311.agent.tools.metadata` returned five Windows Gold models with 39 column entries. The fact model has 14 columns including request_date (DATE). No business rows or inference were requested. `uv run --no-sync --offline python -B -m pytest -q tests/test_agent_metadata.py tests/test_local_agent.py` passed 16 tests in 6.92 seconds. Three new cases covered catalog filtering, missing storage/models and simulated writer contention.

**Phase 10.1 pipeline regression.** A separate temporary Windows environment created with `uv sync --locked --offline --no-group ai` contained neither Strands nor the Ollama SDK. `uv run --offline --no-sync dg check defs` passed YAML and definition loading, with the temporary environment mismatch and existing beta warnings. `uv run --offline --no-sync python -m pytest -q tests --tb=short --show-capture=no` passed 381 tests with 5 expected SDK skips and 34 warnings in 472.95 seconds. The five skipped tests passed separately with AI dependencies. No hosted CI run for this branch yet.

**Final Phase 10.1 example.** After an incorrect generated answer, the system prompt was grounded in the SQLite checkpoint schema. A local Qwen3 run with explicit environment settings correctly explained that the checkpoint stores the watermark, observation ID and extraction bounds. It took 9.25 seconds with 121 input and 33 output tokens. All 13 agent tests passed again in 3.26 seconds, including a new assertion that the verified fact reaches the provider.

**Phase 10.1, December 25, 2026.** The owner observed two local responses taking 5.64 and 5.06 seconds with 95 input tokens each and 35 and 32 output tokens respectively. These runs preceded environment wiring. The wired configuration and provider request were verified offline. All 13 cases in `tests/test_local_agent.py` passed with the AI group, including the owner's independent run. Tests mock the asynchronous Ollama client and require no live inference.

**Phase 9.6, December 25, 2026.** Compose configuration, actionlint and the offline CI image definition check passed. Dagster emitted its existing backfill policy beta warning. Both loopback services were healthy. Mount inspection confirmed named volumes and read-only Streamlit access. Read-only queries confirmed six successes, two stopped schedules, two stopped sensors, two Silver receipts, 15,248 rows each in Silver and Gold facts, 13 passing checks and one warning. No additional ingestion or container recreation was needed. The 373-test result below is from Phase 9.5.

**Phase 9.5, December 25, 2026.** actionlint 1.7.9 and `docker compose config --quiet` passed. The local `urbanpulse-311:ci` build reused cached layers and its offline default definition check passed. A disposable Linux container with networking disabled and only the tests directory mounted read-only ran a fresh dbt parse, validated Dagster YAML and definitions, and passed 373 tests with 34 warnings in 230.31 seconds using `uv run --offline --no-sync python -m pytest -q tests --tb=short --show-capture=no`. The GitHub runner checkout, setup actions and fresh hosted dependency install have not run.

**Phase 9.4, December 25, 2026.** All six Docker jobs succeeded sequentially. December 11 produced 11,212 daily rows. The incremental window [02:50:00, 17:29:42) UTC on December 25 added 4,036 keys. Generation 1 watermark was 02:51:00.970 UTC. Two receipts reconciled to 15,248 unique Silver rows, 15,248 facts and matching summed totals in all three marts. All nine dbt tests passed. Four native checks passed and seven early closures triggered one warning. The narrow sample exercised inserts only. No existing-key updates or full source coverage were demonstrated.

Before and after `docker compose up -d --force-recreate --wait --wait-timeout 150`, SHA-256 digests matched for sorted data-file contents and for the six run IDs, job names and statuses. Streamlit AppTest navigated all three pages both times with matching results. No browser visual review was performed. Both services remained healthy. No triggers were enabled.

**Phase 9.3, December 25, 2026.** Docker Engine 29.9.3 and Compose 5.7.0. `docker compose config --quiet` and `docker compose up -d --wait --wait-timeout 120` passed. Windows already used 3000 and 8501. Docker loopback probes on 3001 and 8502 returned HTTP 200. Streamlit queried Dagster over the Compose network and found the expected assets, two stopped schedules and two stopped sensors. Mount inspection confirmed read-only dashboard data access. Startup verified one API and one Silver writer slot. After `docker compose up -d --force-recreate --wait --wait-timeout 150`, both services were healthy, both volume markers survived and were removed, the writer queue limit was verified and run count was zero. Persistence of actual ingestion outputs remains untested.

**Phase 9.2, December 25, 2026.** Docker Desktop built `urbanpulse-311:phase9` (local image ID prefix `75900844b49b`, linux/amd64, Python 3.12.16, 1,148,178,375 bytes). The rebuild reused dependency layers. `docker run --rm --network none urbanpulse-311:phase9` passed component YAML and definition checks with the existing backfill policy beta warning. A second disposable container verified the non-root user, writable runtime directories, matching instance configuration, empty data directory, dashboard imports and five models and nine tests in the manifest. No dbt models or tests ran. No host mounts or published ports. The owner reported Engine 27.2.0. Recheck the engine before publishing ports.

**Phase 9.1, December 25, 2026.** Windows validation passed 31 focused tests with 15 warnings in 67.48s using `uv run --locked --offline pytest -q` on runtime configuration, all four dashboard modules, dbt analytics and backfill tests. HTTP calls were mocked. The dbt renderer handled explicit roots, Windows profiles and simulated Linux HOME. A separate `dbt parse --no-partial-parse` generated a temporary manifest. `uv run --offline --no-sync dg check defs` validated YAML and loaded definitions against the existing project manifest. Docker CLI 27.2.0 and Compose 2.29.2 were detected during planning. The Linux engine was unreachable then. Linux execution remains unverified.

**Phase 8.5 (December 25).** Improved daily chart spacing, status accents and failure severity labeling. Added a local demo walkthrough. `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 366 tests with 34 warnings in 433.21 seconds. `uv run --offline --no-sync dg check defs` validated YAML and loaded definitions with the backfill policy beta warning. Final browser styling remains unverified. No deployment.

**Phase 8.4.** All ten offline dashboard tests passed in 22.50 seconds (`uv run --locked --offline pytest -q tests/test_dashboard.py tests/test_dashboard_business.py tests/test_dashboard_health.py tests/test_dashboard_quality.py --tb=short --show-capture=no` using the four explicit file paths in the walkthrough). Live read-only AppTest verified four native passes, one native warning and nine dbt passes. The saved closure evaluation reported 463 early closures and displayed both SQL blocks. No SQL or checks were rerun. The owner shared the browser view showing 13 passes, one closure warning and zero failures.

**Phase 8.3.** `uv run --locked --offline pytest -q tests/test_dashboard.py tests/test_dashboard_business.py tests/test_dashboard_health.py --tb=short --show-capture=no` passed eight tests. Live read-only AppTest at 2026-12-25 07:25 UTC showed 22 successes, one failure and zero active runs across 23 recognized executions in the latest 50 instance runs. The chart and Gold detail table rendered. The owner shared the Pipeline Health browser view. The 48-hour threshold measures processing age. The Bronze search covers the latest 25 incremental materializations.

**Phase 8.2.** `uv run --locked --offline pytest -q tests/test_dashboard.py tests/test_dashboard_business.py --tb=short --show-capture=no` passed six tests covering filters, navigation, cache refresh, writer contention, snapshot isolation, invalid modes, empty data and stale updates. A local AppTest run matched all five KPIs to an independent read-only Gold query. The 15 agencies reconciled to 385,506 requests. Coverage is partial across 2,520 represented dates. Browser sizing after the change awaits visual review.

**Phase 8.1.** `uv run --locked --offline pytest -q tests/test_dashboard.py --tb=short --show-capture=no` passed two AppTest tests covering page navigation, unavailable metrics, snapshot labeling and invalid modes. The owner shared the initial browser view.

**Phase 7.1 (December 24, 2026 Pacific).** The owner ran `uv run dbt --version` and `uv run dg check defs`, then `uv run dbt debug --profiles-dir .` in analytics. Definitions loaded, both YAML files validated and the connection to `nyc311.duckdb` succeeded with target `gold`.

**Phase 7.2 complete.** The owner queried `main.silver_311_current` directly and through `source()` with `dbt show`. Both returned 385,506 rows. The owner previewed five rows and dbt successfully created `gold.stg_311_requests` as a view. The fact model SQL uses `ref()` and preserves early closures while excluding them from resolution hours. The owner confirmed creation of `gold.fct_311_requests`. The daily mart SQL groups requests by creation date and counts status at fact refresh. The owner reported successful daily mart validation. The owner reported successful borough and agency builds. The borough preview summed to 385,506 requests. Nine `unique` and `not_null` tests are defined in `analytics/models/schema.yml`. The saved `analytics/target/run_results.json` confirmed all five not-null tests and four uniqueness tests passed with zero failures.

**Phase 7.3 complete.** The owner ran `uv run dbt build --profiles-dir .` from `analytics`. Matching invocation IDs in `target/run_results.json` and `target/manifest.json` verified one view, four tables and nine passing tests in 2.06 seconds. The manifest links staging to the Silver source, the fact to staging and all three marts to the fact. The source declares `nyc311_silver_requests_current`.

**Phase 7 final cleanup.** `GoldTranslator` assigns the five dbt models to `gold`. The full `uv run --locked --offline pytest -q --tb=short --show-capture=no` suite passed 356 tests in 400.57 seconds with 34 warnings including Dagster beta and deprecation notices. Tests verified grouping, Silver lineage, writer controls and check selection. `uv run --offline --no-sync dg check defs` validated component YAML and loaded definitions. Reload the code location to see the new group.

**Phase 7.4 live validation.** In-memory execution of the offline registry and both graph tests passed with Dagster beta warnings. The dbt source resolves to the existing Silver key. The analytics job selects five models and nine checks with the shared writer tag and pool. The quality job selects only five native checks. The owner confirmed CLI validation and shared the connected lineage graph. Dagster run `d7b7a7a3-4853-460d-8645-502377d82d05` succeeded with one step, five Gold materializations and nine successful check evaluations. The matching dbt build reported 2.72 seconds. The live build preceded the display group change. See the [walkthrough](docs/dbt-analytics.md).

**Phase 6 SQL metadata follow-up (December 24, 2026 Pacific).** All five checks expose validation and investigation SQL on new evaluations. The owner reported an early-closure warning. The live records were not inspected. `uv run --locked --offline pytest -q tests/test_checks.py tests/test_definitions.py tests/test_jobs.py tests/test_sensors.py --tb=short --show-capture=no -x` passed 18 tests with one beta warning. Both SQL fields ran against passing and failing temporary fixtures. `uv run --offline --no-sync dg check defs` passed. The full-suite result below predates this enhancement.

**Phase 6 (December 24, 2026 Pacific).** `uv run --offline --no-sync dg check defs` validated component YAML and loaded definitions. The focused suite passed 18 tests. `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 354 tests in 360.66 seconds with 32 warnings including Dagster beta and deprecation notices. Temporary fixtures verified all five passing and failing evaluations, the WARN severity, exclusion of superseded daily versions, missing receipts and a blocking ERROR stopping a downstream asset. The checks-only job made no HTTP requests or asset materializations in tests. Live data and UI results remain unverified.

**Phase 5.7.4 (December 23, 2026 Pacific).** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 351 tests in 360.81 seconds with 23 warnings including Dagster beta and deprecation notices. `uv run --offline --no-sync dg check defs` validated component YAML and loaded all definitions. Read-only reconciliation verified three incremental manifests and matched three current daily and three committed incremental observations to Silver receipts. All 375,533 Silver keys were distinct. No observations were pending and no conflicts were open. This verifies local processing, not source completeness. Recurring dispatch and live failure delivery remain untested.

**Phase 5.7.3 (December 23, 2026 Pacific).** Restarted Dagster and verified six healthy daemons, one slot per pool and a limit of one concurrent tagged writer run. Both stopped schedules returned one request each in preview. Manually launched source health (540f5fdb-02af-4350-9537-ee58c91f7515) and incremental (7221942b-e92e-4eaf-90c0-791313052d4f). Both succeeded. During the writer run, incremental schedule and Silver catch-up previews skipped. The failure sensor preview initialized. All triggers stayed stopped. Automatic dispatch and real failure handling remain untested live.

The verified Bronze manifest recorded 158,523 rows in 159 pages, 4,627,448 bytes and zero HTTP retries. Generation 3 scanned [2026-12-22T01:32:28.494Z, 2026-12-24T03:20:05Z) and advanced the source watermark to 2026-12-24T02:33:49.314Z. Silver grew from 340,459 to 375,533 distinct keys with three daily and three incremental receipts, zero open conflicts and no pending observations.

**Phase 5.7.2 (December 23, 2026 Pacific).** Applied the project migrations to a disposable copy, then the idle local data root. SQLite quick_check passed at user_version 2. Both legacy generations retained NULL end_utc. The watermark stayed at 2026-12-22T02:32:28.494Z. Counts and aggregate row hashes matched the backup for all 340,459 current requests and five receipts. All keys were distinct. Silver reported no pending observations and its new conflict table was empty. A new Dagster instance handle verified one slot each for nyc311_api and nyc311_silver_writer and a one-run urbanpulse/writer=silver limit. No active runs, running instigators or pending pool steps before or after. Existing daemon and webserver processes were not restarted. No live source requests.

**Phase 5.7.1 (December 23, 2026 Pacific).** No active runs, backfills, pending pool steps or stored running triggers at inspection. Fourteen successful runs and one prior failure, followed by nine successes. The local backup under `urbanpulse_runtime/backups/phase5.7.1-20261224T030117Z` contains data and dagster_home. All 89 SHA-256 entries verified and copied SQLite databases passed quick_check. Data file sizes and modification times were stable across capture. This is a local backup, not an atomic cross-store snapshot or a restore drill.

The backup contains 340,459 Silver rows and distinct keys. Three daily and two incremental receipts matched all five eligible identities and manifest digests. SQLite generation 2 has watermark 2026-12-22T02:32:28.494Z and legacy user_version 0. The conflict table is absent. Only the API pool has a one-slot limit. The active YAML uses defaults. No new live runs or migrations.

**Phase 5.6 (2026-12-23).** 16 targeted offline tests passed in 37.75 seconds with 13 Dagster beta and deprecation warnings. [Evidence and limits](docs/jobs-schedules-sensors.md#isolated-evidence-and-limits) include the latest of four missed ticks and reuse of an interrupted tick ID. Tests reopened temporary instances and intercepted scheduler submission. No live service, working databases or NYC endpoints were used. No full-suite run.

```powershell
$env:PYTHONUTF8='1'
uv run --locked --offline pytest -q tests/test_daemon_lifecycle.py tests/test_failure_monitor.py tests/test_definitions.py --tb=short --show-capture=no -x
```

**Phase 5.5 (2026-12-23).** 56 targeted tests passed in 181.70 seconds with 11 Dagster beta and deprecation warnings. Two subsequently added tests passed separately for tag-only writer detection and preservation of an existing instance YAML without a queue rule. Offline definition checks and registry listing passed. The isolated queue simulation admitted one competing request, blocked the next during startup and admitted it after failure. A direct Silver step waited for a held slot and replay applied no duplicate observations. No live daemon, runtime upgrade, full suite or live NYC requests.

```powershell
$env:PYTHONUTF8='1'
uv run --locked --offline pytest -q tests/test_concurrency.py tests/test_backfill.py tests/test_partition_recovery.py tests/test_schedules.py tests/test_sensors.py tests/test_definitions.py tests/test_jobs.py tests/test_failure_monitor.py --tb=short --show-capture=no
uv run --locked --offline pytest -q tests/test_concurrency.py -k 'existing_instance or tag_only'
uv run --offline --no-sync dg check defs
uv run --offline --no-sync dg list defs --json
```

**Phase 5.4 (2026-12-23).** 30 targeted offline tests passed in 69.36 seconds with the existing backfill policy beta warning. The registered sensor logged one summary for an isolated failed Silver job and submitted no second run. Synthetic cases covered unrelated runs, daily backfill identifiers, conflict classification, redaction and missing metadata. Definition checks passed. No full-suite run, live daemon activation or external delivery.

```powershell
$env:PYTHONUTF8='1'
uv run --locked --offline pytest -q tests/test_failure_monitor.py tests/test_sensors.py tests/test_definitions.py tests/test_schedules.py --tb=short --show-capture=no
uv run --offline --no-sync dg check defs
uv run --offline --no-sync dg list defs --json
```

**Phase 5.3 (2026-12-23).** 21 targeted tests passed in 62.96 seconds with the existing backfill policy beta warning. Isolated sensor evaluations covered coalescing, late daily work, repeat keys, receipt mismatch, conflicts, database contention, pending intent, maintenance, active writers, backfills and failed recovery. Definition and registry checks passed. No full suite, live daemon run or NYC requests. Measure metadata discovery latency and validate cross-trigger concurrency before activation.

```powershell
$env:PYTHONUTF8='1'
uv run --locked --offline pytest -q tests/test_sensors.py tests/test_definitions.py tests/test_schedules.py --tb=short --show-capture=no
uv run --offline --no-sync dg check defs
uv run --offline --no-sync dg list defs --json
```

**Phase 5.2 (2026-12-23).** 33 targeted tests passed in 74.01 seconds. Eleven Dagster warnings covered backfill_policy beta status and internal use of deprecated schedule environment_vars and AssetSelection.sources. YAML and definitions validated. The offline registry listed four assets, four jobs, two resources, two schedules and zero sensors. Tests verified stopped defaults, cron overrides, invalid configuration, tick key stability, maintenance and writer skips. No full suite, live daemon ticks, activation or NYC calls.

```powershell
$env:PYTHONUTF8='1'
uv run --locked --offline pytest -q tests/test_schedules.py tests/test_jobs.py tests/test_definitions.py tests/test_backfill.py --tb=short --show-capture=no
uv run --offline --no-sync dg check defs
uv run --offline --no-sync dg list defs --json
```

**Phase 5.1 (2026-12-23).** 20 targeted tests passed in 40.52 seconds with six existing Dagster native backfill deprecation warnings. YAML and definitions validated with the existing backfill_policy beta warning. The registry matched section 7. No full suite, live API runs or UI launches in this milestone.

```powershell
$env:PYTHONUTF8='1'
uv run --locked --offline pytest -q tests/test_jobs.py tests/test_definitions.py tests/test_backfill.py --tb=short --show-capture=no
uv run --offline --no-sync dg check defs
uv run --offline --no-sync dg list defs --json
```

**Phase 4.8.8 (2026-12-22).** 113 targeted offline tests passed in 63.82 seconds on the working tree at baseline `d8e840f`. Six new cases damaged the latest manifest, latest Parquet or an earlier checkpoint entry with metadata skipping enabled and disabled. Forced scans stopped before HTTP without advancing progress or adding publication files. Dagster validated YAML and loaded definitions with the existing backfill policy beta warning. The full-suite result below predates this fix. No live validation.

```powershell
$env:PYTHONUTF8='1'
uv run --locked --offline pytest -q tests/test_incremental_publication.py tests/test_incremental.py tests/test_checkpoints.py tests/test_silver.py tests/test_definitions.py tests/test_socrata_resource.py tests/test_observation_store.py --tb=short --show-capture=no -x
if ($LASTEXITCODE) {exit 1}
uv run --offline --no-sync dg check defs
```

**Phase 4.8.7 final offline review (2026-12-22).** The working tree on feature/nyc311-incremental-ingestion at baseline `d8e840f` passed 297 tests in 226.28 seconds. Six deprecation warnings came from Dagster's internal use of AssetSelection.sources during native backfill tests. Dagster also warned that backfill_policy is in beta. The lockfile, TOML, component YAML and definition loading passed. The registry listed four assets and two resources.

```powershell
$env:PYTHONUTF8='1'
uv run --locked --offline pytest -q --tb=short --show-capture=no
uv lock --offline --check
uv run --offline --no-sync dg check toml
uv run --offline --no-sync dg check yaml
uv run --offline --no-sync dg check defs
uv run --offline --no-sync dg list defs --json
```

Compared the working tree with local main at `62dbe91`. The 38 changed paths include the DuckDB dependency and lockfile. No tracked ignored files, runtime data paths or matches for the credential patterns checked were found. No live NYC requests or live database upgrades were performed for this review. Earlier Phase 4.7 trials do not validate the new cutoff or migration against the live runtime.

**Phase 4.8.6 (2026-12-22).** On feature/nyc311-incremental-ingestion at baseline d8e840f, all 107 targeted tests passed in 59.22 seconds. Dagster validated component YAML and loaded definitions with the existing backfill policy beta warning.

```powershell
$env:PYTHONUTF8='1'
uv run --locked --offline pytest -q tests/test_incremental_publication.py tests/test_incremental.py tests/test_checkpoints.py tests/test_silver.py tests/test_definitions.py tests/test_socrata_resource.py tests/test_observation_store.py --tb=short --show-capture=no -x
if ($LASTEXITCODE) {exit 1}
uv run --offline --no-sync dg check defs
```

Verified both daily promotion orders, pinned reads, retention of an omitted key, receipt replay, the original cutoff after an interrupted commit, and catch-up from an older DuckDB copy. An offline comparison detected an extra receipt against older SQLite. Operators must still perform that check before resuming writes. No live API calls, runtime restores or full-suite run in this milestone.

Phase 4.8.5 (2026-12-22) reviewed the local observation store, Silver asset, merge rules and existing test cases on feature/nyc311-incremental-ingestion at baseline d8e840f. Silver discovers one promoted daily ID per date. Superseded files remain readable by ID. An existing row absent from the next snapshot survives, so a rebuild from current pointers can differ. See [selection examples and proposed tests](docs/incremental-ingestion-design.md#485-daily-versions-and-observation-history). Documentation only. No runtime tests rerun or live data accessed.

Phase 4.8.4 (2026-12-22) reviewed local changes on feature/nyc311-incremental-ingestion at baseline d8e840f against publication, checkpoint and receipt code and existing offline test cases. Follow the [recovery matrix](docs/incremental-ingestion-design.md#484-recovery-matrix) before restarting after a restore. Stop if Silver has incremental receipts absent from SQLite. Documentation only. No tests rerun, live data access or mixed-time restore drill. The proposed drill remains outstanding.

Phase 4.8.3 (2026-12-22) passed 77 offline tests with `uv run --locked --offline pytest -q tests/test_incremental_publication.py tests/test_incremental.py tests/test_checkpoints.py tests/test_silver.py tests/test_definitions.py tests/test_socrata_resource.py`. `uv run --offline --no-sync dg check defs` passed with the existing backfill policy beta warning. Verified fixed query bounds, exclusion at the cutoff, pending recovery, mixed legacy/v2 ledger reads and changed-cutoff rejection. The [upgrade procedure](docs/partitions-backfills.md#manual-incremental-bronze) requires no new launch setting. The first incremental writer upgrades the project ledger. Live migration and NYC query behavior remain untested. A bounded query cannot guarantee snapshot consistency or complete CDC.

Phase 4.8.2 (2026-12-22) passed 11 offline tests with `uv run --locked --offline pytest -q tests/test_incremental_publication.py tests/test_definitions.py`. `uv run --offline --no-sync dg check defs` passed with the existing backfill policy beta warning. Mocked runs verified same-marker scans by default, explicit skips, force refresh, expiry, marker changes and pending recovery. No live probe. Reload the code location and materialize normally to scan the overlap. Only set `allow_publication_skip: true` to accept possible detection delays. Repeated nonempty scans can publish duplicate candidates.

Phase 4.8.1 on branch baseline `d8e840f` passed 17 offline Silver and definition tests and `dg check defs` (backfill policy beta warning). Tests covered rollback, durable reports across reopen, retries, reporting failure and Dagster failure metadata. No live database validation in this step.

Inspect [open conflicts](docs/incremental-ingestion-design.md#481-silver-conflict-recovery) before retrying Silver. If reporting failed, restore database write access and retry. Source timezone, publication marker reliability, changes arriving outside the overlap and deletion coverage remain unconfirmed.

**Phase 4 review, December 22.** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 287 tests in 196.51 seconds with six Dagster deprecation warnings. `uv run --offline --no-sync dg check defs` validated all component YAML and definitions with the existing backfill policy beta warning. Live cross-publication business changes are deferred to Phase 11.

**December 22 publication check before Phase 4.8.2.** The incremental asset checks the last verified publication before fetching pages. A matching marker, schema and overlap allow a skip for 24 hours. See [current run controls](docs/partitions-backfills.md#manual-incremental-bronze). All 46 targeted offline tests passed across incremental extraction, publication, checkpoints, Silver and definitions. dg check defs passed with the existing beta warning. Verified local marker 1797906738 and reloaded Dagster. Live skip validation remains pending.

**December 22 incremental defaults.** The initial scan defaults to midnight UTC 14 days before launch. Subsequent scans use the floor stored in SQLite. After 13 targeted offline tests passed, dg check defs loaded the definitions and the reloaded UI reported all incremental fields optional. No live scan was launched.

**December 22 storage simplification.** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 284 current tests with six existing deprecation warnings. Retired tests covered the removed writer and migration utility. `uv run --offline --no-sync dg check defs` passed with the existing beta warning. After reload the running UI exposed only data_root for the Bronze IO manager.

**Development cleanup (2026-12-21).** Removed 908 obsolete files from the original baseline archive and the isolated validation runtime, plus empty legacy folders. SHA-256 checks confirmed that the main incremental Parquet, manifest, SQLite checkpoint and Silver DuckDB remained unchanged. Dagster history was retained.

**[Fresh main runtime](docs/partitions-backfills.md#incremental-only-development-reset) (2026-12-21).** After archiving the original daily data and DuckDB, a live combined incremental Bronze and Silver launch inserted 203,023 distinct requests. The single receipt, source fields, timestamps and hashes matched before and after a Silver-only replay. A separate synthetic in-memory test changed 1001 to Closed and rejected a stale version. Existing-key live changes remain unverified.

**[Phase 4.7 live validation](docs/incremental-ingestion-design.md#47-live-incremental-validation) (2026-12-21).** `dg launch` ran profile, baseline Silver, two combined incremental and Silver scans and a Silver-only replay against isolated data. The initial scan matched NYC's 203,023 records. Silver added 18,501 older keys, reaching 1,009,305 unique requests. The 123,597-row overlap and Silver-only replay left business state unchanged. Before the subsequent reset, main Silver held 990,804 rows without an incremental checkpoint. No live update to an existing key was observed.

**Phase 4.6 integration (2026-12-21).** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 320 tests in 223.07 seconds with six existing Dagster deprecation warnings. `uv run --offline --no-sync dg check defs` passed with the existing beta warning. A separate `uv run --locked --offline pytest -q tests/test_silver.py --tb=short --show-capture=no` passed 13 tests, including the combined Dagster run added after full-suite collection. Synthetic tests covered late history, ordered updates, uncommitted observations, manifest/ledger mismatch, recovery and receipt skips. No live API or live data changes. Measure Silver memory on larger observations in approved live validation.

**Phase 4.5 (2026-12-21).** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 316 tests in 208.80 seconds with six existing Dagster deprecation warnings. Six new cases exercise mocked materialization and empty follow-up, failure before and after SQLite commit, pending file corruption, interruption before rename and failed staging. `uv run --offline --no-sync dg check defs` validated YAML and loaded definitions with the existing beta warning. No live incremental run. A hard process termination can leave a stale lock requiring inspection.

**Phase 4.4 (2026-12-21).** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 310 tests in 202.44 seconds with six Dagster AssetSelection.sources deprecation warnings. The 17 new mocked cases cover tied timestamps, short and empty pages, overlap, invalid records, retries, deadline, budget limits and publication changes. `uv run --offline --no-sync dg check defs` passed with the existing backfill_policy beta warning. No live API calls, data resets or live watermark writes. Live API ordering and visibility remain unverified.

**Phase 4.3 (2026-12-21).** `uv run --locked --offline pytest -q tests/test_checkpoints.py --tb=short` passed six tests covering UTC validation, restart, overlap, stale writers, replay, rollback and backup restoration. `uv run --offline --no-sync dg check defs` passed with the existing backfill_policy beta warning. No live extraction or publisher integration.

**[Live bootstrap](docs/partitions-backfills.md#live-90-day-validation) (2026-12-21 UTC).** Backfill `waupkvcf` succeeded for September 22 through December 20, 2026. All 90 Bronze runs and one Silver run passed. Read-only verification matched 990,804 rows and 90 receipts with zero pending observations. December 20 had only 801 rows through 02:46:13. Source completeness remains unverified. No incremental coverage was claimed.

**Backfill orchestration (2026-12-20 Pacific).** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 287 tests in 190.76 seconds. The 12 new tests include native scheduling against a temporary instance. Two synthetic November days triggered Silver once. A failed day blocked it. Key 1001 retained Closed and key 1002 was inserted. Offline previews selected September 22 through December 20, 2026 and November 1 through 30, 2025. No live data was extracted. GraphQL schema validation and mocked submission passed. Dagster internals emitted six AssetSelection.sources deprecation warnings. Offline dg check defs passed with the existing beta warning.

**Silver (2026-12-20 Pacific).** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 275 tests in 163.22 seconds. Eight new Silver tests cover daily loading, synthetic update batches, replay, stale versions, conflict rejection, failed receipt rollback and corrupted input. Offline `dg check defs` and `dg list defs --json` validated YAML and listed three assets with the existing beta backfill warning. Temporary DuckDB files only.



**Phase 4.2.2 (2026-12-20 Pacific).** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 237 tests in 121.10 seconds. `uv run --offline --no-sync dg check defs` validated component YAML and loaded definitions with the existing beta warning. Temporary-root tests exercised interrupted writes, recovery, locking, conflicts and corruption. Hard power loss and live cutover remain untested.

**Phase 4.2.1 (2026-12-20 Pacific).** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 210 tests in 114.60 seconds. `uv run --offline --no-sync dg check defs` validated component YAML and loaded all definitions with the existing backfill policy beta warning. Synthetic in-memory checks only for the new contract. No runtime migration or source reads.

**Phase 4.1 INSERT probe (2026-12-20 Pacific).** Direct API checks for December 20-21 UTC platform creations found no null or equal update times. The newest 180 sampled rows showed the same 84.003-second gap. Marker 1797820339 stayed stable. Initial insert values remain unknown.

**Phase 4.1 live (2026-12-20 Pacific).** One metadata request returned marker 1797820339 again. Deferred the comparison queries. Profile passed. Backfill `rbnknqjn` added 156,654 rows without replacement. Local checks verified 21 payloads, 233,042 distinct keys and one marker. Live worker peaks remain unverified.

**Phase 4.1 offline (2026-12-20 Pacific).** Read-only PyArrow comparison of ten files and local Bronze event history found 21,168 shared keys across two publication markers on December 11–12. No tracked fields changed. Timestamp sensitivity remains unknown. No new API probes or pipeline tests.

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

**Phase 11.5.2 validation (2026-12-26).** `uv lock --check --offline` passed for 176 packages. The lockfile diff changes only the local project version. `git diff --check` passed.

**Phase 11.5.3 (2026-12-26).** A temporary copy of tracked files passed locked offline installation with the AI group, dbt parse, `dg check defs` and `python -m pytest -q tests --tb=short --show-capture=no` (495 passed, 34 Dagster warnings, 559.77 seconds). Compose validation, Docker build and network-disabled container discovery passed. Targeted tracked-file and credential pattern checks found no matches for private runtime artifacts or tested secrets. See [acceptance evidence](docs/v1-acceptance.md) for scope and open live checks.

## 9. Known issues and technical debt

- The SQL row cap bounds returned rows. Query cost and bytes per row still vary. A truncated preview cannot establish the total.
- The Docker image supports the core dashboard and displays setup guidance on the AI page. Use the local AI environment for the demonstration.

- Local Qwen3 reported thinking support limited to true. The false setting is a preference. Structured output completed within the token cap, but an earlier answer misstated the relationship between timestamps and checkpoints. Schema validation cannot establish factual correctness.

- Fresh incremental scans verify the ledger chain and latest committed files. Older files and mixed-time backups still require separate integrity checks.

- Dagster 1.13.35 flags the explicit asset `backfill_policy` parameter as beta. Recheck the one-day policy on upgrade. Pool enforcement depends on using the configured instance.

- Full Parquet verification requires another decoded table. Hard stops may leave locks or temporary files. File replacement and Dagster event recording are separate. Check run lineage after interruptions.
- The cooperative deadline can reject late results but cannot interrupt all blocking operations. Matching counts and publication markers cannot guarantee a consistent snapshot. The 128 MiB Arrow guard excludes Python objects and temporary allocations.
- The profile measures publication recency only when run. Inspect the latest run as well as the last successful materialization. Neither proves complete arrival of recent requests. No automated freshness monitoring is configured.

- The first SQLite startup encountered conflicting migration revisions during concurrent initialization. The launcher now initializes storage before services start. The earlier failed instance and empty temporary instance were retained outside the repository.
- Windows reported disabled stdout/stderr compute log capture. Structured events persisted. Earlier shell shutdown also left child processes listening on port 3000 until explicitly stopped. See [Windows troubleshooting](README.md#windows-troubleshooting) for diagnostics. The suggested `PYTHONLEGACYWINDOWSSTDIO` workaround remains unverified.
- Direct `uv run dg dev` without a configured home can create temporary storage. Later template edits require explicit reconciliation with the active instance file.

## 10. Pending tasks

- Complete the [live acceptance checklist](docs/v1-acceptance.md) and record the validation results.
- MCP, Bedrock, RAG, vector databases, multi-agent architecture and cloud deployment are outside Version 1.0.

- Defer daily partition footer checks, consistent snapshots with concurrent writes, trends, thresholds, scheduled quality checks and remediation.

- Beyond Version 1.0, compare successive live publications for business changes, timestamps and possible deletions. Confirm the source timezone.
- Validate actual Windows sleep, launcher shutdown, daemon recovery and compute log capture under separate approval.
- Investigate 363 closures before creation across 21 days, including 194 on November 30, without rewriting Bronze values. Improve live worker memory sampling before future benchmarks.

## 11. Recommended next steps

1. Review live acceptance gaps and obtain approval for any live checks.
2. Obtain separate approvals for implementation, Git actions and any live validation.

## 12. Git branch and latest commit

The documentation branch `docs/nyc311-video-demo` starts from `f08a0a9`, the merge of [PR #14](https://github.com/raobhaskara/urbanpulse-311/pull/14) and the target of tag `v1.0.0`. [Post-merge CI](https://github.com/raobhaskara/urbanpulse-311/actions/runs/52072045148) passed on retry after a Docker registry error.

- Local HEAD at Phase 4.8.8 review was `d8e840f`. The Phase 4.8 hardening changes were uncommitted at review time.
- The [Phase 4 branch](https://github.com/raobhaskara/urbanpulse-311/tree/feature/nyc311-incremental-ingestion) starts from `62dbe91` (Phase 3 PR #5). See the [latest commit](https://github.com/raobhaskara/urbanpulse-311/commits/feature/nyc311-incremental-ingestion) for the current review revision.

## 13. Last updated date

2026-12-26 (America/Los_Angeles).
