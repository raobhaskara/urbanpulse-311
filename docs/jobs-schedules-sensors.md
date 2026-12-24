# Phase 5 jobs, schedules and sensors

Design for UrbanPulse 311 at commit `3027bac` on `feature/nyc311-jobs-schedules-sensors`.
Phases 5.1–5.6 have offline coverage. Phase 5.7.2 verified local configuration and migrations. Phase 5.7.3 tested two manual live jobs and trigger previews. Further live execution requires approval.

**Phase 5.7.4 (December 23, 2026 Pacific).** `uv run --locked --offline pytest -q --tb=short --show-capture=no` passed 351 tests in 360.81 seconds with 23 warnings including Dagster beta and deprecation notices. `uv run --offline --no-sync dg check defs` validated component YAML and loaded all definitions. Read-only reconciliation verified three incremental manifests and matched three current daily and three committed incremental observations to Silver receipts. All 375,533 Silver keys were distinct. No observations were pending and no conflicts were open. Source completeness remains uncertain. Recurring dispatch and live failure delivery remain untested.
Each milestone needs separate approval. Live requests and enabling automation
require explicit approval even after the definitions exist.

## Existing system

- [The entry point](../src/urbanpulse_311/definitions.py) loads the defs folder.
  [The YAML instance](../src/urbanpulse_311/defs/nyc311_source/defs.yaml)
  binds [SocrataProfileComponent](../src/urbanpulse_311/components/socrata_profile_component.py).
  Its build_defs registers four assets, SocrataResource as `socrata` and
  BronzeParquetIOManager as `bronze_parquet`. It registers four jobs, two schedules and two sensors. All triggers default to stopped.
- [Profile](../src/urbanpulse_311/assets/source_profile.py) checks metadata,
  schema, publication freshness and one sample row. The warning and stale
  defaults are 36 and 48 hours. The [HTTP resource](../src/urbanpulse_311/resources/socrata.py)
  owns retries with up to four attempts. Keep the optional SOCRATA_APP_TOKEN
  in the environment. Keep Dagster retries disabled on the API assets.
- [Daily Bronze](../src/urbanpulse_311/assets/bronze_requests.py) selects a
  completed New York creation day from 2020-01-01 onward. Keep one partition
  per run, half-open created_date windows, date-specific empty approval,
  immutable versions, daily locks, operation seals and promotion pointers.
- [Incremental Bronze](../src/urbanpulse_311/assets/bronze_incremental.py)
  is unpartitioned. Fresh scans use the committed floor, a one-hour overlap
  and an exclusive UTC cutoff fixed at launch. The first floor defaults to
  midnight UTC 14 days before launch. Preserve composite pagination,
  ledger and last-publication verification, writer lock and pending intent.
  Both skip and forced refresh remain off by default.
- [Silver](../src/urbanpulse_311/assets/silver_requests.py) consumes promoted
  daily pointers first, then SQLite-committed incremental generations. One
  DuckDB transaction per observation updates current rows and its receipt.
  Conflicts roll back that observation and are reported separately.
- The [instance template](../config/dagster.yaml) defines operation pools
  and a one-run limit for tagged Silver writers. The [launcher](../scripts/start-dagster.ps1) sets
  DAGSTER_HOME under the user's urbanpulse_runtime directory and runs
  dg dev. [Initialization](../scripts/initialize_instance.py) checks the
  nyc311_api and nyc311_silver_writer pools for one slot each.
  The template is separate from any existing instance configuration.

## 5.1 Explicit asset jobs

An asset describes a result. A job names which assets should execute together.
A run is one execution of that job. Registration alone launches nothing.

| Registered job | Exact assets in execution order | Launch |
|---|---|---|
| `nyc311_source_health_job` | `nyc311_source_profile` | Unpartitioned, manual |
| `nyc311_incremental_job` | `nyc311_bronze_incremental` then `nyc311_silver_requests_current` | Unpartitioned, manual |
| `nyc311_historical_job` | `nyc311_bronze_requests` | One completed creation date per run, manual |
| `nyc311_silver_recovery_job` | `nyc311_silver_requests_current` | Unpartitioned, manual, no source requests |

### Why these boundaries

Use `define_asset_job` with explicit `AssetSelection.assets(...)` for each
row. Selection includes only the named assets. Dependency edges order
selected assets. Selecting Silver alone does not execute its parents.
Avoid wildcard, group and recursive upstream selection because they can
pull in the partitioned daily asset or add future assets unintentionally.

Profile lineage remains visible. A separate health run is advisory.
A failed health check does not automatically block historical recovery or
incremental scans. Bronze still enforces its own source checks. Selecting
profile in the same job would turn it into a blocking prerequisite.

The incremental job gives one end-to-end run. If Bronze fails, Silver waits
for a later successful run or manual recovery. If Bronze commits and Silver
fails, run Silver alone. A Bronze recovery, empty scan or opted-in skip
can still let Silver process earlier work, including daily observations.
A recovered Bronze run completes the old intent only. A fresh scan requires
another launch. Silver fails when neither path has eligible input. For a
new empty environment, bootstrap manually with an approved Bronze-only
materialization and verify eligible input before enabling the combined
schedule. Preserve this behavior and test the empty-first-run case.

Let Dagster infer the historical job's daily partition definition from
its sole asset. Silver has no daily partition key. Keep the historical job
Bronze-only so selecting a range never implies one Silver run per day.
For a single manual date, follow with Silver recovery if needed. Keep
[urbanpulse_311.backfill](../src/urbanpulse_311/backfill.py) for combined
ranges. It previews 90 completed days or one complete month, verifies
assets and both operation slots, then submits a native asset backfill with daily
Bronze partitions and one downstream Silver target. It does not invoke
the named historical job. Inspect ambiguous submissions before retry.
Daily loads must never advance the incremental checkpoint.

### Registration and UI

[The jobs module](../src/urbanpulse_311/jobs.py) declares four selections
and labels each with `urbanpulse/workload`. The component passes the jobs
to Definitions alongside the same assets and resources. These tags identify
workloads. They do not impose queue limits.

After reloading the code location, open Jobs and select a name to inspect
its graph and run history. Use the launchpad for one execution. Only the
historical job needs a partition key. Direct asset materialization and the
existing range launcher remain available. Launching health, incremental or
historical work may contact NYC. Registration alone performs no work.

On December 23, 2026, dg listed four explicit jobs, four assets, two
resources and zero schedules or sensors. The [job tests](../tests/test_jobs.py)
use mocked HTTP, isolated storage and in-process execution. They cover
job boundaries, valid and invalid dates, failure propagation, empty bootstrap,
Silver catch-up and receipt replay. The [definition test](../tests/test_definitions.py)
blocks network access. The existing native backfill tests passed alongside
these tests. No live job, UI execution or daemon behavior was tested.

## 5.2 Schedules

[The schedule factory](../src/urbanpulse_311/schedules.py) registers two
UTC schedules with DefaultScheduleStatus.STOPPED. Inspect the schedules
in the code location after reload. Leave both stopped. Enabling a schedule
requires separate approval and the controls in sections 5.5–5.7.

| Schedule | Default UTC cron | Job and timing |
|---|---|---|
| nyc311_incremental_schedule | `0 */2 * * *` | nyc311_incremental_job at 00:00, 02:00 and every even hour |
| nyc311_source_health_schedule | `30 */6 * * *` | nyc311_source_health_job at 00:30, 06:30, 12:30 and 18:30 |

The first cron field selects minutes, the second selects hours and the
remaining three allow every calendar day. UTC avoids daylight saving
ambiguity. Historical partitions still follow the New York calendar.

Set optional NYC311_INCREMENTAL_CRON and NYC311_HEALTH_CRON overrides
in the code location environment using the samples in [.env.example](../.env.example).
Restart the local process after changing its environment. Dagster rejects
invalid cron expressions during definition loading. Remove the override
to restore defaults. Neither cron setting enables its schedule.

Health uses ScheduleDefinition because it only needs a clock and a job.
Incremental uses @schedule to make a decision at each scheduled instant.

1. NYC311_INCREMENTAL_MAINTENANCE=true returns SkipReason before checking
   runs. The default is false. Invalid boolean text fails definition loading.
   This flag pauses both incremental schedule and Silver catch-up requests. It leaves
   health, manual runs and existing queued or running work alone.
2. Look for pending, queued, starting, started, suspended or canceling
   writer jobs and direct runs with explicit writer asset selections.
   A match returns SkipReason with the run ID and status. A profile run
   alone does not block incremental work. Existing API pool limits apply.
3. Otherwise emit one RunRequest with a stable key based on the logical UTC
   tick. Evaluating the same instant twice produces the same key. No run
   config overrides the SQLite floor, watermark, overlap or scan cutoff.
   A skipped tick submits nothing. The next eligible tick starts from
   persisted ingestion progress.

For example, a 10:00 tick skips if a Silver recovery job is running.
At 12:00 the schedule evaluates again. The shared guard also checks active
backfills between runs. A check cannot reserve the writer. Pause scheduled
ingestion for maintenance. Daemon restart tests remain future work. [Offline tests](../tests/test_schedules.py) evaluate
ticks without enabling schedules or sending requests to NYC.

## 5.3 Silver catch-up sensor

[nyc311_silver_catchup_sensor](../src/urbanpulse_311/sensors.py) targets
nyc311_silver_recovery_job. It defaults to STOPPED with a 300-second minimum
between evaluations. Actual latency also depends on daemon availability.
No cursor is used. Each tick reads metadata again without contacting NYC,
reading Parquet payloads, initializing stores or updating the watermark.

1. Skip during maintenance, an active backfill or queued/running ingestion
   or Silver work. Use read-only metadata from the configured data root.
2. List current daily UUIDs and digests plus committed incremental entries.
   Compare type, UUID and digest with silver_processed_observations. Ignore
   staging, superseded versions and uncommitted files. Pending incremental
   intent blocks catch-up until Bronze recovery finishes.
   One new daily pointer can arrive even when the SQLite generation is unchanged.
3. An absent Silver directory is treated as first use. Before activation,
   verify the data root and backups. A missing database in an existing
   Silver folder or an inconsistent incremental receipt fails evaluation.
   Open conflicts or recognized DuckDB writer contention produce a skip.
   A legacy database needs the current Silver tables before activation.
4. Yield SkipReason for no work or a blocked condition. Otherwise coalesce
   pending observations into one RunRequest. Derive its run key from the
   stable sensor name and a digest of sorted pending identities and hashes.
   Silver rediscovers inputs at execution, so this is a trigger, not a frozen batch.
5. A failed run may already own its key. Do not mint random replacement keys.
   Suppress repeated attempts for an unresolved failing observation, even
   if more data arrives. Inspect conflicts and use manual recovery after repair.
   The most recent failed or canceled recovery job blocks automatic
   requests until a successful manual recovery job. An open conflict
   blocks the sensor even if unrelated observations arrive.

The guard checks all active backfills on the shared instance, including
those between runs. It uses the pinned Dagster BulkActionStatus enum.
Review this dependency on upgrade. A preflight read cannot reserve a
writer slot. Metadata scan cost grows with ledger and receipt counts.
Measure tick duration before live activation. Keep automation stopped.

[Offline tests](../tests/test_sensors.py) cover late daily arrivals, unchanged
checkpoints, pending intent, repeated ticks, busy databases, receipt mismatches
and failed recovery. Live daemon deduplication and restart remain unverified.
Defer AutomationCondition rules. Materialization events alone cannot prove
a committed observation lacks a receipt. Avoid a second trigger for Silver.

### Four different kinds of state

| State | Owner and scope | What it tells us |
|---|---|---|
| Run key | Dagster, scoped to the sensor or schedule tick | Whether a request was already launched in that scope. Different triggers can still race. |
| Sensor cursor | Dagster instance, per sensor | Where an evaluator can resume looking. It can be rebuilt. |
| Watermark | Project SQLite, control/nyc311.sqlite | Greatest accepted source update timestamp. Advances only through verified incremental commits. |
| Receipt | DuckDB, silver/nyc311.duckdb | Which exact observation was transactionally applied to Silver. |

For example, if a 10:00 scan commits through 09:52 and Silver fails, the
next normal scan can start at 08:52, clamped to the floor. Silver recovery
uses the missing receipt. Resetting a cursor cannot undo either database.

## 5.4 Local failure monitoring

[nyc311_run_failure_sensor](../src/urbanpulse_311/failure_monitor.py) uses
`@run_failure_sensor` and defaults to STOPPED. It monitors failed runs in
this Dagster repository. It recognizes the four named jobs and direct or
backfill runs identified by selected NYC 311 assets or known implicit job
steps. It ignores unrelated runs. No external delivery, HTTP request,
checkpoint update or retry is performed by the sensor.

After separately approved activation, inspect the sensor tick logs for
the JSON event `nyc311_run_failure`. Use run_id to find the original
failed run. The summary includes the job, known selected assets and failed
steps, UTC run end time, validated daily partition and backfill ID when
available. Missing time or identifiers appear as null. Early failures may
have no failed steps. The reason is a Dagster category, UNKNOWN when
missing, or SILVER_CONFLICT for a reported Silver conflict. Raw messages,
tracebacks, arbitrary tags, configs and source rows stay out of the summary.
This filtering does not alter Dagster's original run logs.

A healthy sensor tick can report a failed job. A stopped sensor does not
monitor runs. Inspect cancellations, failed schedule or sensor ticks and
daemon outages separately. Use the [offline tests](../tests/test_failure_monitor.py)
for examples of synthetic and in-process failures. Review the
[recovery matrix](incremental-ingestion-design.md#484-recovery-matrix)
before retrying a failed operation.

## 5.5 Concurrency and duplicate prevention

- Keep the existing one-slot nyc311_api operation pool across profile and
  both Bronze assets. It limits HTTP operations but does not serialize
  whole jobs or DuckDB writes.
- The Silver asset uses one nyc311_silver_writer operation slot. Every
  Dagster execution using the configured instance competes for that slot,
  including direct materialization and the Silver step of a native backfill.
  External DuckDB writers remain outside Dagster's control.
- The incremental and recovery jobs and both automated requests carry
  `urbanpulse/writer=silver`. The queued coordinator limits this group to
  one active run. Direct launches and historical work can lack this tag.
  The Silver operation pool protects the write even in those runs.
- Both triggers skip on maintenance, active writer jobs, explicit writer
  asset selections, the shared tag, or an active instance backfill. The
  backfill check is intentionally instance-wide. The health schedule
  continues to use the API pool. Pause automatic writers for maintenance.
- A preflight query can race with another tick. Run keys do not deduplicate
  across triggers. Queue limits can serialize duplicates without removing
  them. Retain publication locks, generation validation, pending recovery,
  conflict handling and transactional receipt checks as the final safeguards.
  An extra scan may still publish repeated candidates. Do not promise
  exactly-once execution.

### Existing instance setup before activation

1. Keep triggers stopped and confirm no queued or running work. Back up
   the active DAGSTER_HOME/dagster.yaml before an approved configuration change.
2. Review [config/dagster.yaml](../config/dagster.yaml). Merge its concurrency
   settings into the existing file, preserving unrelated settings and limits.
   Resolve conflicting legacy run queue settings before starting. The launcher
   only copies the template when the active file is absent.
3. On the next approved launcher startup, initialization creates missing
   single-slot pool limits. Conflicting explicit limits stop startup without
   being overwritten. A missing queue rule emits a warning and leaves manual
   startup available. The warning does not disable previously enabled ticks.
4. Verify the queue rule and both slot counts in the same persistent instance
   before automation. A combined backfill now requires both slots idle in
   GraphQL preflight. This check makes no reservation.

[Offline tests](../tests/test_concurrency.py) model competing requests by
evaluating both against idle state before queueing either. They use the
pinned daemon admission method on temporary SQLite storage, simulate
failure and release, and exercise a direct Silver step against an occupied
slot. A live daemon and multiple real workers still need separate validation.

## 5.6 Daemon lifecycle and restart

The local dg dev process hosts development services including a daemon.
Stopping it or suspending Windows interrupts evaluations. Persistent
DAGSTER_HOME preserves instance metadata, ticks and sensor state across
normal restarts. It cannot keep the service running. Use one daemon owner,
the same code location, stable names, the same data root and unchanged
credentials. Do not run a second daemon alongside dg dev. A supervised
always-on deployment is a later decision.

Stopped defaults apply to newly registered definitions. Existing enabled
state can survive reload. Before any approved activation or restart,
inspect actual instance toggles and pause automation for maintenance.
Verify heartbeat, pools, queued runs, backfills, locks, pending intent,
checkpoint consistency and Silver receipts before resuming. Never clear
locks or reset cursors to force progress. Resolve pending publication first.
A recovery-only Bronze launch may need a separate fresh scan.

The installed Dagster 1.13.35 scheduler in
`dagster/_scheduler/scheduler.py` keeps only the latest due tick when
multiple ticks are due for a schedule without a partition set. Do not count
on replay of every missed interval or ticks while disabled. Reconcile the
watermark and receipts after downtime. A long gap may exceed extraction
limits. Stop for an approved bounded recovery plan if this happens.
A later query cannot reconstruct every intervening source change.

### Windows restart checklist

1. **Planned stop.** Record the last successful incremental generation,
   watermark and run IDs. Stop both schedules and both sensors and verify
   their actual states. Check queued runs and backfills. Allow active writers
   to finish. Stopping a trigger does not cancel accepted work.
2. **Shut down once.** Use Ctrl+C in the launcher terminal. Before a restart
   inspect the listener and remaining worker or daemon processes. Do not
   terminate an unidentified process. A free UI port alone cannot establish
   that the daemon stopped. These PowerShell checks are read-only.

   ```powershell
   Get-NetTCPConnection -LocalPort 3000 -State Listen -ErrorAction SilentlyContinue
   Get-CimInstance Win32_Process |
       Where-Object { $_.CommandLine -match 'dagster|dg dev' } |
       Select-Object ProcessId, ParentProcessId, Name
   ```

3. **Unexpected shutdown or sleep.** Check whether the original process
   resumed. If instance state is uncertain, inspect the same persistent
   home with the daemon offline before restarting services. A restart can
   resume previously enabled triggers and queued work immediately. Do not
   assume the maintenance flag stops health ticks, failure monitoring or
   queued runs. Keep the service down if state cannot be reconciled.
4. **Preflight.** Verify the intended DAGSTER_HOME, data root and code
   location. Treat an unexpected empty home or missing checkpoint as a
   restore problem. Compare Bronze history, SQLite and Silver using the
   [recovery matrix](incremental-ingestion-design.md#484-recovery-matrix).
   Do not initialize a new home to bypass missing history.
5. **Approved restart.** From the repository root use
   `.\scripts\start-dagster.ps1` once. Confirm the API and Silver slots,
   queue rule, recent scheduler, sensor and queued-run coordinator
   heartbeats, and loaded definitions. Inspect the Runs and Automation
   views for outstanding work. A reachable UI is insufficient evidence of
   healthy daemon evaluations. An unhealthy daemon cannot report its own
   failure through the run failure sensor.
6. **Reconcile before resuming.** Finish pending Bronze intent under the
   original floor, then check Silver receipts. Obtain live approval before
   any recovery run, fresh scan or activation. A large gap or uncertain
   source coverage needs a bounded review. Record the before and after
   watermark and receipt counts. Keep unapproved triggers stopped.

### Isolated evidence and limits

[Lifecycle tests](../tests/test_daemon_lifecycle.py) reopen temporary
SQLite-backed instances with the same identity and simulate the following.

| Scenario | Observed result |
|---|---|
| Missing heartbeat, fresh heartbeat, one-hour gap and replacement | Scheduler health changed from unhealthy to healthy, stale and healthy again. |
| A stored schedule or failure sensor is running | Stored state survives reopening despite stopped defaults. Explicit stop also persists. |
| Four ticks due at 02:00, 04:00, 06:00 and 08:00 UTC | The scheduler evaluated only 08:00. A repeated pass did not evaluate it again. |
| A 02:00 tick was STARTED and no newer tick was due | The scheduler resumed the same tick ID. |
| A failed run occurred after initial failure sensor evaluation | The stored cursor found one failure after reopen. Persisting its advanced position suppressed repeat reporting. |
| Bronze publication interrupted before SQLite commit | Catch-up deferred. Original publication recovered without NYC HTTP. Repeated catch-up evaluations produced one stable key. Silver inserted once and the next evaluation skipped. |
| Silver retained a receipt after the checkpoint went missing | Catch-up rejected inconsistent history without creating a replacement ledger. |

Tests use the pinned scheduler iterator with submission intercepted, synthetic
heartbeat records and explicit persistence of sensor state. Silver catch-up
recomputes from receipts without a cursor. These tests do not establish
exactly-once event delivery, real daemon process survival, Windows sleep
behavior or live queue recovery. Recheck internal scheduler APIs on upgrade.

## 5.7 Controlled live validation — separate approval required

Keep all automation stopped through offline validation. Before any live run,
agree on the data root, API budget, observation window, stop time and
operator. Back up Bronze, SQLite and DuckDB consistently. Validate the
checkpoint v2 upgrade on a copy first. Confirm no competing writer or
pending recovery. Separately approve manual live runs and each activation.

Start with one health check, then one incremental run with eligible Bronze
input. Reconcile the cutoff, observed maximum, generation, receipt digests,
row actions and open conflicts. Observe two scheduled intervals before
considering the catch-up sensor. Use synthetic failures in isolation.
Stop triggers at the end of the approved window, inspect queued and active
runs, then reconcile again. Disabling a trigger does not cancel a run.

Stop on unexpected API volume, overlapping writers, a failed integrity
check, a stuck generation or unexplained missing receipts. Preserve evidence.
Do not reset runtime state.

### Outstanding evidence

- Phase 5.7.2 verified the SQLite upgrade and queue settings in a fresh
  instance handle. Phase 5.7.3 verified the restarted queue and one bounded scan.
  Schedule and sensor previews exercised writer guards without automatic dispatch.
  See PROJECT_STATUS.md section 8 for run IDs and reconciliation. The
  [Phase 4 review](incremental-ingestion-design.md#phase-48-mentor-review)
  distinguishes offline coverage from earlier live evidence.
- Keep publication skipping opt-in. Cross-publication business changes,
  timezone semantics, late visibility beyond one hour, deletions and
  historical completeness remain uncertain. Revisit live comparisons in
  Phase 12. Polling current rows cannot guarantee complete CDC.
- The older-DuckDB catch-up and older-SQLite comparison were tested
  offline. Mixed-time restore still requires operator checks. Rehearse
  coordinated restoration with damaged backups before trusting unattended
  recovery. Keep live worker memory measurement and Windows shutdown
  behavior on the review list.
