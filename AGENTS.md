# UrbanPulse 311 - Engineering Instructions

## Project Objective
Build an independent, production-oriented
data engineering platform using NYC 311
public data.

## Technology Stack
- DuckDB for Phase 4 Silver current state and processing receipts
- Streamlit and Plotly for the dashboard
- Python 3.12
- uv for dependency management
- Dagster OSS
- dbt Core, dbt-duckdb and dagster-dbt for Phase 7 analytics
- HTTPX for bounded Socrata reads
- PyArrow for the Bronze contract and local Parquet storage
- pytest for offline resource, contract and asset tests

- Docker and Docker Compose
- GitHub Actions CI
- Optional local Strands Agents SDK, Ollama and Pydantic for Phase 10.1

## Development Approach
- Review changes for data integrity, reliability and maintainability.
- Use the dagster-expert skill for Dagster tasks.
- Explain concepts and architectural decisions
  before implementation.
- Do not implement entire phases automatically.
- Request approval before major architectural
  changes.
- Prefer incremental, testable implementations.
- Explain generated code and relevant design
  trade-offs.

## Engineering Standards
- Use modern Dagster APIs.
- Use type hints and structured logging.
- Design for idempotency and recoverability.
- Include automated tests.
- Never hardcode credentials.
- Do not commit large datasets or database files.
- Document architectural decisions.
- Use environment variables for configuration.

## Engineering Scope
Cover assets, resources, IO managers,
partitions, backfills, jobs, schedules,
sensors, asset checks, retries, concurrency,
observability and deployment.

## Current Phase

Phase 10.5 freezes Version 1.0 functionality. Limit local SQL output to
1,000 rows and Streamlit history to ten exchanges. Preserve the three-turn
context window and send summaries for results over 100 rows or 12,000
serialized characters. Run offline tests with the locked ai group in CI.
Phase 11.5.3 completed offline validation for 1.0.0. Live acceptance remains open.
Keep the release unpublished pending validation and approval. Preserve measured results
and distinguish separate runtimes. Keep personal notes outside the repository.
Use docs/v1-acceptance.md for live evidence. Publication
of media, releases and Git actions requires separate approval.
Defer MCP, Bedrock, RAG, vector databases, multi-agent work and cloud deployment.

Phase 10.4.5 enables dynamic tool selection in Streamlit and the terminal. Separate job success,
incremental publication/recovery and individual model materializations.
Timestamp order is a warning signal and cannot establish data completeness.
Phase 10.4.2.1 classifies step exceptions only after run verification.
Keep exception text local and transient. Return fixed messages and
allowlisted classes only. A matched symptom does not prove root cause.
Phase 10.4.2 adds standalone failure discovery and run details. Keep
selected assets distinct from confirmed failed steps. Never expose raw
logs, exception text or arbitrary tags. Report incomplete history.
Phase 10.4.1 provides a standalone get_recent_runs tool. Reuse
urbanpulse_311.dagster_monitoring for read-only history. Keep Streamlit
caching in the dashboard and Strands imports in the optional agent layer.
Keep monitoring read-only. Hide diagnostic evidence, SQL and usage behind
Show technical details. Business Analytics, Pipeline Health and Failure
Investigation suggestions only draft questions. Never invoke the agent on selection.
Keep printing, process exits and .env loading outside the shared function.
Only explicit submissions may trigger inference. Keep prior results in session
state. Send bounded excerpts from at most three answers or clarifications,
excluding result tables and errors. Clear context on New chat or provider/model
change. Show successful tools separately from proposed SQL and keep unavailable
usage distinct from zero.
Require one successful metadata
lookup before a single restricted SQL query. Keep the gold_agent demo
metadata-only. Preserve SQLGlot validation and rebuilt statements with
bound filter values. Use DISTINCT for lists. Keep bounded results local and send only
summary metadata for large tables. Mock both SDKs
in tests. Keep keys outside Git and do not run billable inference without approval.
Keep reads short, read-only and restricted to approved Gold columns.
Phase 10.1
remains a standalone, tool-free CLI example. Keep Strands and Ollama
in the optional `ai` group. Run its offline tests with
`uv run --locked --offline --group ai python -m pytest tests/test_local_agent.py tests/test_agent_metadata.py tests/test_agent_sql.py tests/test_agent_analytics.py -v`.
Keep Dagster discovery, Docker and
Streamlit independent of the optional SDK. Do not claim live diagnosis or
guaranteed thinking suppression. Keep existing diagnostics read-only.
Phase 9 merged through PR #11 after hosted CI passed.
Keep recorded sample counts separate from fresh checkout behavior. Keep Docker
Dagster on host loopback port 3001 and Streamlit on 8502 to coexist
with Windows. The Docker checkpoint starts at 2026-12-25T02:50:00Z.
The sample demonstrated inserts only. Keep triggers stopped and obtain
separate approval for further live runs. Phase 9.5 adds the GitHub Actions
workflow. Keep CI on locked dependencies. Record hosted results only after verifying
the workflow run for the pushed revision.
Keep the Docker build context allowlisted and generate the dbt manifest
before discovery. Preserve the read-only dashboard mount.
Preserve Windows defaults. Keep Docker volumes isolated from host runtime
data and CI independent of live NYC requests and private settings. Obtain
approval before building images, launching services or running live ingestion.
Public hosting is outside Phase 9. Distinguish
incremental job success from published or recovered Bronze data. Keep missing
results separate from violations and failure severity separate from the
actual check result. Keep the UI separate from Dagster discovery. Use short
read-only DuckDB connections and supported Dagster APIs. Keep Streamlit bound to localhost. Never expose runtime paths,
secrets or raw logs. No public deployment without approval. PostgreSQL is
out of scope. Phase 9 covers Docker and GitHub Actions CI, Phase 10 the AI
reliability agent and Phase 11 system documentation and release preparation.

## Phase 7 safeguards

Phase 7.1 configured analytics/profiles.yml for the existing DuckDB file.
The owner runs dbt manually from analytics with --profiles-dir .
Keep Silver in main and target gold. Avoid concurrent Silver and dbt writers.
Phase 7.2 registered Silver and built the staging view and fact table.
Phase 7.3 verified a manual `dbt build` of all five models and nine tests.
Phase 7.4 registered the manual analytics job. Offline graph checks passed.
The owner validated the CLI and ran the analytics job successfully. Generate the ignored
manifest before discovery on a fresh checkout (docs/dbt-analytics.md).
Phase 7 cleanup passed 356 offline tests and definition validation.
Keep dbt models in the gold group. Preserve the Silver asset key, shared writer
pool and five native quality checks.

## Phase 6 safeguards

Phase 6 uses five non-blocking native asset checks and a manual checks-only
job. Keep validation read-only, use synthetic failures and preserve the
Phase 5 job boundaries. Keep validation and investigation SQL in check
metadata aligned with the tested queries. See docs/data-quality-reconciliation.md.

## Phase 5 safeguards

Phase 5.1 registers four manual jobs through SocrataProfileComponent.
Keep the historical job daily Bronze-only and the range launcher separate.
The incremental job selects incremental Bronze and Silver. Silver recovery
must stay offline. See docs/jobs-schedules-sensors.md. Phase 5.2 registers two UTC schedules stopped by default.
Phase 5.3 adds a stopped Silver catch-up sensor. Preserve read-only
receipt comparison, maintenance and writer guards. No cursor is required.
Phase 5.4 adds a local run failure sensor. Keep summaries limited to known
identifiers and failure categories. Never copy exception text or launch
retries from this sensor. Phase 5.5 adds one nyc311_silver_writer operation slot and a shared
urbanpulse/writer=silver queue limit of one for incremental and recovery
jobs. Preserve explicit limits. Verify the active instance configuration
before enabling anything. Phase 5.6 covers isolated restart and missed-tick recovery. Follow the
Windows restart checklist in docs/jobs-schedules-sensors.md. A stopped
default does not override stored trigger state. Phase 5.7.1 inspected and backed up the local runtime. Phase 5.7.2
verified SQLite v2, Silver conflict storage, both pools and queue configuration
through a fresh instance handle. Phase 5.7.3 verified the restarted queue, live health and incremental jobs,
Silver reconciliation and trigger previews. Phase 5.7.4 passed offline regression and local reconciliation.
Phase 5 merged through PR #7. Defer
extended uptime, sleep and disaster recovery exercises. Keep all triggers stopped by default. Live runs and activation need explicit approval.

## Phase 4 safeguards

Phase 4.8.1 adds durable Silver conflict reports. Capture details before
rollback, persist diagnostics separately and never issue a receipt for a
failed observation. Phase 4.8.3 adds fixed UTC scan ends. Keep skipping opt-in.
Phase 4.8.4 documents recovery in docs/incremental-ingestion-design.md.
Reconcile Bronze, SQLite and Silver before resuming after a restore.
Phase 4.8.6 tested isolated DuckDB catch-up and compared newer receipts
with older SQLite offline. Keep the restore preflight manual.
Phase 4.8.5 documents daily version selection. Keep Silver discovery
limited to promoted daily pointers and committed incremental generations.
Preserve superseded files for future history analysis.
Phase 4.8.8 requires checkpoint-chain and latest publication validation
before any fresh incremental API read. force_refresh overrides only the
optional metadata skip. Preserve pending recovery first. Phase 5 covers
jobs, schedules and sensors. Defer live cross-publication validation of
business-field changes beyond Version 1.0.
Default the initial scan to midnight UTC 14 days before launch. Reuse the committed floor on subsequent runs. The old daily
archive and isolated trial data were deleted. See docs/partitions-backfills.md.
Backfill waupkvcf and Silver reconciliation succeeded. Treat December 20
as potentially incomplete. Obtain separate approval for a bounded recheck
at a newer publication. Never seed a watermark from the historical load.

Accepted Phase 4 decision - use :updated_at for candidate selection,
text unique_key for identity and versioned business-field hashes for
same-key change detection. Preserve Bronze observations. Keep the
row-level comparison separate from the v1 payload integrity digest.
Use urbanpulse_311.backfill for a combined historical load. Preview first.
Default to 90 completed New York days or one complete requested YYYY-MM.
Include one downstream Silver target. Bronze-only runs do not trigger Silver. Historical backfills
must never advance incremental coverage.
Phase 4.6 - Silver daily and incremental discovery and shared upserts. Keep SQLite
extraction progress separate from transactional DuckDB receipts. Process
only verified eligible observations. Read daily pointers first, then committed
incremental generations using read-only SQLite. Skip matching DuckDB receipts before opening payloads and validate
each new observation. Preserve one transaction per observation. Phase 4.7
first ran in an isolated trial. Only the main incremental data remains. Obtain fresh approval
for another live run or cutover. Compare changes at a newer publication.
Phase 7 covers dbt and analytics. Use one versioned daily writer for all runs.
Use isolated test roots and mocked HTTP. Use recovery_operation_id with the original operation UUID for
recovery before extraction. Preserve operation seals and intents.
Never bypass stale locks or auto-promote imports and replays.
See docs/immutable-bronze.md. Daily v1 requires exactly one part and
both metadata keys. Fresh live backfills require separate approval.
The approved INSERT probe is complete. Null or equal platform timestamps
are unsuitable for detecting new keys in this sample. A newer publication
is needed to evaluate changes. Phase 4.3 SQLite checkpoint tested offline.
Start at explicit UTC floor then reread 60 minutes from the source maximum,
clamped to that floor. Freeze one exclusive UTC end for every page and retry.
Preserve legacy unbounded observations. Recover the original manifest end.
Never use the end as W. Page to empty under a
deadline. Commit only verified incremental publications. Empty scans and
failures preserve W. Phase 4.4 extract_updates stages Arrow pages only.
Discard staging on failure. Phase 4.5 registers nyc311_bronze_incremental.
Allow an optional UTC bootstrap floor override. Resolve pending.json before new scans.
Only SQLite-committed incremental UUIDs are eligible for Silver. Verify
the manifest and payload first. Live validation requires separate approval.
Keep the historical and incremental publication paths separate.
Recover pending publication first. Scan by default. Skip update pages
only with allow_publication_skip=true and a verified
matching marker, schema and overlap within 24 hours unless force_refresh
is set. Preserve pending Silver processing on metadata-only runs.
See docs/incremental-ingestion-design.md. Require separate approval for
live probes and each implementation milestone. Use synthetic data for offline checks.
Never infer complete CDC from :updated_at or seed progress from daily files.
See docs/phase-3-review.md. Live backfill worker peaks remain unknown.
Validate memory sampling on a synthetic worker before a future benchmark.
Before future approved
runs, inventory and preserve existing target files.
Keep one partition per run. All three API assets must use the nyc311_api pool.
Verify its single operation slot on the same persistent instance before live
runs. Preserve explicit instance limits and investigate configuration conflicts.
The approved probe and 14-day backfill are complete. Obtain approval before further live runs.
Use simulated failures and temporary files for recovery exercises.
Keep digest v1 compatible with the ordered Phase 2B source projection.
Verify temporary Parquet contents and observation metadata before replacement.
Reject zero rows by default. Only use empty_approved_for after explicit
approval of that exact verified date. Never replace nonempty data with zero
rows.
Use nyc311_daily_partitions from partitions.py for completed New York days
starting 2020-01-01. Keep half-open local midnight windows across DST.
The timezone is a project assumption. Calendar completion does not establish
source completeness. Update docs/partitions-backfills.md after each milestone.
Use exactly one completed partition key per Bronze execution. Derive the
source window from Dagster. Do not restore the source_date asset setting.
The December 11, 2026 live trial and rerun are complete. Keep further trials subject to approval.
Keep the unpartitioned profile dependency. Bronze can run independently.
Retain per-day source validations and the reservation through IO manager teardown.
Use temporary storage for tests. Preserve atomic replacement and daily locking.
Resolve one completed Bronze day from the IO context's asset partition key.
Read the mapped upstream day, which may differ from the downstream run day.
Validate lineage against the output key before publication. Never fall back
to manual dates. Use mocked HTTP and temporary files until live approval.
Preserve original timestamp strings and text identifiers. Use half-open
source date windows. Keep the 44-field baseline distinct from the projection.
Retain retry and drift diagnostics and share one deadline per extraction.
Keep both creation-date bounds on every daily count and page. Never publish partial results.
Keep future runtime files outside Git and OneDrive.
Keep API reads bounded. Never issue full-table counts during profiling.
Use synthetic fixtures and mock the HTTP transport in tests.
The resource owns HTTP retries. Avoid multiplying attempts in Dagster.
Keep definition loading offline. The Socrata profile component registers
four assets and two resources through defs/nyc311_source/defs.yaml.
Update the registry smoke test when adding definitions intentionally.
Treat publication freshness as a point-in-time measurement, separate
from request completeness. The approved one-row probe is complete. Further live extraction and publication require approval.
Do not implement later phases without approval.

## GitHub Flow

- Keep `main` stable. Start a short-lived branch from an up-to-date
  `main` for each logical change. Address review feedback on that branch.
- Use lowercase, hyphenated names with a prefix such as `feature/`,
  `fix/`, `docs/`, `refactor/`, `test/` or `chore/`.
- Route changes to `main` through a reviewed pull request. Do not commit
  or push directly to `main`.

## Conventional Commits

Use `type(scope): description` with an optional scope and a concise,
imperative subject. Choose `feat`, `fix`, `docs`, `test`, `refactor`,
`chore`, `ci` or `perf` according to the change. For example,
`docs: explain local Dagster startup`.

## Pull requests and approvals

- Review the full branch diff against the target branch. Check for
  credentials, generated files, runtime data and breaking changes.
  Run applicable validation and tests. Report failures and skipped checks.
- Include the summary, motivation, changes, architecture decisions,
  validation results, risks, limitations, documentation updates and
  follow-up tasks in the pull request. Mark inapplicable items explicitly.
- Resolve review feedback and check required reviews and checks before merging.
- Codex must obtain explicit user approval for each action involving
  staging, committing, pushing, opening a pull request, merging or
  deleting a branch. Approval covers only the actions named. A commit
  approval does not authorize a push. A push or favorable review does
  not authorize a merge.
- Require separate explicit approval for force pushes or rewriting
  shared history.

## Project Status Maintenance
After each significant implementation milestone, update
PROJECT_STATUS.md and the current phase in AGENTS.md in the same task.
Keep its 13 sections current for engineering reviews.
Verify the implementation, Git branch and HEAD, and record the date,
validation commands, outcomes, limitations and next steps.
Separate observed results from earlier checks and proposed work.
Only mark milestones complete when supported by evidence.
