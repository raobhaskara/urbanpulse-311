# Phase 3: Daily partitions and historical backfills

## Initial 90 days and later months

The [launcher](../src/urbanpulse_311/backfill.py) submits a single native
Dagster OSS asset backfill. Preview from the repository root without a
running server, network access or writes to the pipeline data root.

```powershell
uv run --locked --offline python -m urbanpulse_311.backfill
uv run --locked --offline python -m urbanpulse_311.backfill --month 2025-11
```

The default selects the last 90 completed New York creation days from the
same Dagster calendar as Bronze, excluding today. On December 21, 2026
in New York that is September 22 through December 20 inclusive. A month
argument selects the whole specified calendar month, including leap days.
November 2025 has 30 keys. Reject partial, future or pre-2020 months.
The default is recalculated on each invocation, including at launch.
Repeat launches create new observations. This is an explicit bootstrap,
not an automatic rolling refresh on every server startup.

### Launch and monitoring

After separate live approval, run the project launcher, check source health
and available disk space, and review existing activity and target paths.
Run the relevant preview command with `--launch` appended. The uv offline
option concerns package resolution only. Launching submits real API work.
The local webserver and daemon must be running with the intended data root.
The command checks both assets and one idle operation slot each for
nyc311_api and nyc311_silver_writer
on 127.0.0.1 port 3000, submits once and prints the backfill ID. Monitor
that ID in Dagster. Submission is asynchronous. After an uncertain response
inspect existing backfills before retrying. Avoid simultaneous launches
against one DuckDB database.

Each selected day gets its own nyc311_bronze_requests run. Dagster tracks
the targeted dependencies and requests the single unpartitioned
nyc311_silver_requests_current asset once all selected days materialize.
It does not require historical days outside the selected window. A failed
day blocks that Silver request. Review failed runs and resume the original
backfill where appropriate. If repairing a day independently, select Silver
after recovery. An unrelated manual
Silver run can read already promoted days while a backfill is incomplete.

For a UI-initiated equivalent, include both assets in the same backfill,
select only the intended Bronze dates and launch. For a Bronze-only launch, run Silver separately.

Silver scans eligible current pointers across all available days and skips
matching receipts. For a November 2025 backfill, a missing key is inserted,
an older version of an existing key is skipped, and a newer version can
update that key. Equal-time conflicting values fail for investigation.
Historical runs never read or advance an incremental extraction watermark.
Capture the separate bootstrap boundary before a live initial load when
the incremental checkpoint is available.

[Offline tests](../tests/test_backfill.py) check 90-day and month targets,
the GraphQL schema and mocked submission, and native scheduler iterations
against a temporary Dagster instance. Two days are materialized with
synthetic responses. The failure case withholds Silver. The test uses
internal scheduling helpers specific to the pinned Dagster release.
No live backfill is implied by these tests.

## Incremental-only development reset

On December 21, 2026 the old Bronze dataset and DuckDB moved to
`~/urbanpulse_runtime/before_incremental_20261221`. Dagster event history
was retained. Old daily materializations no longer represent active files.

Main run `ede5982e-d38f-420f-bcf1-bca8a63bebfa` started with no checkpoint,
daily pointers or Silver database. The two incremental-sync assets used
the configuration below with a 600-second deadline and immutable Silver.
The December 15 UTC floor selects update times across creation dates.
It does not provide full historical coverage. Keep this floor on future runs.

The scan published 203,023 records in 204 pages with zero retries under
marker 1797820339. Silver inserted every key once. Watermark
2026-12-21T02:32:28.786Z gives the next inclusive start of
2026-12-21T01:32:28.786Z. Silver-only replay
`89fbb990-4984-44cc-a0a6-931b8a08d5e4` skipped the sole receipt and read
zero input rows. Full row comparisons and current-state checksums matched.

## Phase 4.7 validation scope

The [live incremental trial](incremental-ingestion-design.md#47-live-incremental-validation)
used a separate copy of the 90-day baseline. The old 990,804-row archive and isolated trial were deleted after the fresh main load. Only the main incremental files remain.

## Manual incremental Bronze

Reload the code location and select only `nyc311_bronze_incremental` in
the bronze group. This unpartitioned asset makes live NYC requests.
Click Materialize. The first scan uses midnight UTC 14 days before the current UTC date,
1,000 rows per page and a 600-second scan deadline. Further scans start
60 minutes before the saved maximum, clamped to the initial floor.
Each scan fixes an exclusive UTC end at launch, rounded down to the second.
For example, with a 10:00 watermark and an 11:30 launch, the default window
is [09:00, 11:30) UTC. A maximum of 11:12 advances the watermark to 11:12.
The next scan starts at 10:12 and can retrieve rows stamped exactly 11:30.
Check end_utc in Dagster metadata. No additional launch setting is needed.

Before upgrading, stop old writers and back up the project checkpoint
with its Bronze files. The first incremental writer upgrades SQLite to v2
automatically. Avoid running older writers against the upgraded ledger.
Recovery uses the original manifest cutoff, including legacy unbounded runs.

Set NYC311_INCREMENTAL_FLOOR_UTC during setup to override the project
default. Keep the same floor once SQLite records the first batch.

By default each fresh run scans the overlap even if rowsUpdatedAt matches.
Repeated scans can publish the same keys again and increase API and disk usage.
Pending recovery still runs first. The optional skip can delay detection if
the marker fails to reflect a source change. `force_refresh: true` overrides
only the optional skip. Every fresh scan checks the ledger chain and latest
committed manifest and Parquet file before contacting NYC. If validation
fails, follow the recovery matrix below. No launch setting bypasses these checks.

With skipping enabled, when the newest verified commit is under 24 hours old and the dataset
marker, schema fingerprint and overlap match, the asset reports
`status=skipped` with zero data pages. Dagster still records a successful
materialization. Silver can process earlier pending observations.
The next launch after 24 hours repeats the overlap scan. Skips and empty
scans keep the previous checkpoint and create no published observation.

To opt into the metadata-only check for a run, use this configuration.

```yaml
ops:
  nyc311_bronze_incremental:
    config:
      allow_publication_skip: true
```

A nonempty scan publishes one manifest and one Parquet file under
`bronze/erm2-nwe9/incremental/<run-uuid>/` and records the commit in
`control/nyc311.sqlite` under the runtime data root. Check status in the
materialization metadata. Empty means no checkpoint change. Recovered
means an earlier pending observation was completed without a fresh scan.
Use the [recovery matrix](incremental-ingestion-design.md#484-recovery-matrix) before retrying interrupted writes or restoring backups.

## Silver catch-up

If Silver rejects a daily observation, inspect the [conflict report](incremental-ingestion-design.md#481-silver-conflict-recovery) before retrying. Earlier committed observations remain available.

After reloading the code location, select only `nyc311_silver_requests_current`
to apply existing observations without an API call. Ensure the local DuckDB
file is available to a single writer. Click Materialize with the defaults.

For a separately approved live sync, select both `nyc311_bronze_incremental`
and `nyc311_silver_requests_current`. Click Materialize selected. No creation-date selection is needed. Daily
backfill runs can also pick up pending committed incremental observations.

When you backfill a date twice before running Silver, only the latest
promoted copy for that date is eligible. Earlier copies stay in Bronze.
See [daily versions and observation history](incremental-ingestion-design.md#485-daily-versions-and-observation-history)
for the effect on existing rows and rebuilds. Phase 4.8.6 verified both
run orders offline with a key missing from the second copy.

Silver checks promoted daily pointers first and committed SQLite generations
second. At least one observation of either kind must exist. Incremental
Bronze alone leaves Silver unchanged. Check processed_daily,
processed_incremental, skipped_observations and row-action counts in the
Silver materialization. If Silver fails after a successful publication,
correct the reported error and rerun Silver alone. Previously committed
observations are skipped. A missing or corrupt pending part must be
recovered from the original verified files before retrying.

## Phase 4.4 incremental scans

The [incremental engine](incremental-ingestion-design.md#44-source-driven-scan)
orders on Socrata update time and text key across all creation dates.
Selecting a daily partition still executes the original creation-date scan.
No incremental materialization is registered yet.

## Phase 4.3 checkpoint boundary

Historical materializations never seed or advance the [source-driven checkpoint](incremental-ingestion-design.md#43-separate-durable-progress-from-page-position).
The SQLite ledger is tested offline. Daily backfill behavior is unchanged.

## Live 90-day validation

On December 21, 2026 UTC (December 20 Pacific), profile run
`276501f8-a085-4ada-9409-e54c8328046d` succeeded with 44 business fields.
Backfill `waupkvcf` completed successfully in 33m 10s. All 90 New York
creation dates from September 22 through December 20 ran serially.
Silver run `b7089b79-e554-453c-a346-a4e6fb9d1191` followed the last
Bronze run and took 96.39 seconds. All 91 runs succeeded.

| Check | Observed result |
| --- | --- |
| Bronze | 90 immutable observations, 990,804 rows, 34,574,110 Parquet bytes |
| Bronze API | 1,040 pages, 1,400 HTTP attempts, zero retries, no reported schema drift |
| Silver | 990,804 inserts, 990,804 distinct keys, 90 receipts |
| Read-only reconciliation | All rows, business hashes, markers and receipts matched. Zero observations pending replay. |

The initial load exercised inserts. Updates and stale-row protection
remain covered by synthetic tests. No incremental watermark advanced.
Peak worker memory remains unmeasured.

All observations shared publication marker `1797820339` (02:32:19 UTC
on December 21). Among 201 distinct `:updated_at` values, 98,703 rows
shared 02:31:04.783 UTC on December 21. The maximum was 02:32:28.786 UTC,
9.786 seconds beyond the marker. Keep the key tie-breaker and avoid
inferring incremental coverage from either maximum or marker.

| Creation date | Rows | Latest source creation time |
| --- | ---: | --- |
| 2026-12-18 | 11,112 | 23:59:43 |
| 2026-12-19 | 9,127 | 23:59:59 |
| 2026-12-20 | 801 | 02:46:13 |

**December 20 may be incomplete.** A completed calendar day can still
have unpublished records. The cause and source timezone remain unconfirmed.
After separate approval and a newer publication, repeat that single day
with immutable IO and Silver. Compare observations by key, update timestamp
and business hash. Preserve the original observation and investigate missing
keys before inferring deletions. The baseline also preserved 942 closures
earlier than creation.

## Phase 3.1 calendar

[The daily definition](../src/urbanpulse_311/partitions.py) models the date
on which NYC created a service request. The first key is `2020-01-01`,
the earliest creation date observed in [source exploration](source-analysis.md).
Completed dates are eligible for selection on the Bronze asset. It does not fetch records, create files or record materializations.

The calendar uses `America/New_York`. This is a project assumption because
NYC supplies offset-free creation timestamps. Publisher confirmation remains
pending. Preserve source timestamps as received. Keep ingestion times in UTC.

### Availability and boundaries

`end_offset=0` exposes a day when the next local midnight arrives. At
04:59:59 UTC on December 20, 2026, New York is still on December 19.
The newest completed key is December 18. At 05:00 UTC the key December 19
becomes available. In summer that midnight falls at 04:00 UTC.

For key `2026-12-11`, the intended source filter is

```sql
created_date >= '2026-12-11T00:00:00'
AND created_date < '2026-12-12T00:00:00'
```

A request at the next midnight belongs only to the next partition.
Use the calendar's local boundaries for the source predicate. Use UTC
for measuring elapsed time across daylight saving transitions.

| New York key | Next midnight date | Elapsed hours |
| --- | --- | ---: |
| 2024-02-29 | 2024-03-01 | 24 |
| 2026-03-08 | 2026-03-09 | 23 |
| 2026-11-01 | 2026-11-02 | 25 |
| 2026-12-11 | 2026-12-12 | 24 |

A completed calendar day can still receive late requests or corrections.
Calendar availability, API publication freshness and data completeness
are separate observations. The calendar alone cannot prove completeness.

### Offline verification

Run `uv run --locked --offline pytest tests/test_partitions.py -q`.
[The tests](../tests/test_partitions.py) supply fixed UTC instants and check
the first eligible key, exclusion of earlier and incomplete days, winter and
summer cutoffs, contiguous windows, leap day, year rollover and DST duration.

## Phase 3.2 partitioned Bronze asset

After reloading the code location, open the Bronze asset and use Materialize
to select a single completed date. Review the selection before launching.
Launching makes real API calls and publishes another observation. Live trials
and backfills require separate approval. Remove `source_date` from saved
run configuration. The usual override is `page_size` (1 to 1,000). The optional
`empty_approved_for` exception is restricted to one verified day.

The [asset](../src/urbanpulse_311/assets/bronze_requests.py) checks that the
selection covers one key. It takes local dates from Dagster's partition time
window and verifies the start matches the key and the end is the next day.
These dates drive the lock, count queries, pages, lineage and output path.
The native materialization event and its metadata identify the partition.

### Dependency and health checks

The unpartitioned profile is shared by all days. Dagster infers the default
all-partitions mapping for this edge. There is one logical upstream profile
and no corresponding daily profile key. The dependency passes no row data.
When both assets run together, Bronze waits for the profile to succeed.
A Bronze-only selection does not execute or require a prior profile.

Run the profile separately to check publication freshness before a backfill.
Each extraction still validates dataset identity, fields, primary key,
publication stability, page order, uniqueness, window bounds and counts.
The freshness threshold belongs to the profile alone.

Offline integration tests use an ephemeral instance, mocked HTTP and
temporary Parquet files. They verify a leap-day selection, profile-only
and combined runs, failure cleanup and invalid selections. The December 11
file remained unpartitioned until the Phase 3.6 trial.

## Phase 3.3 partition-aware Parquet IO

The [Parquet IO manager](../src/urbanpulse_311/io_managers/parquet.py)
requires one completed daily asset partition. It validates the key against
the NYC calendar before choosing a path. A missing, malformed, pre-2020,
future or multi-day selection fails. A manual `source_date` in config or
metadata cannot select a file.

| Operation | Date source | Verification |
| --- | --- | --- |
| Write | `OutputContext.asset_partition_key` | Extraction start and exclusive end, run ID, row count, table lineage, creation dates and existing reservation |
| Read | `InputContext.asset_partition_key` | Stored schema, required values, window, dataset ID, contract version, consistent run lineage and creation day |

See [daily storage](immutable-bronze.md) for the pointer and observation paths.

A downstream execution date can differ from its input date. The
[offline integration test](../tests/test_immutable_io.py) defines a
test-only asset with a previous-day time window mapping. A December 12,
2024 execution reads the December 11 table without extracting Bronze again.
The project registers no new downstream asset. Multi-day reads remain
unsupported until an explicit loading and memory policy is defined.

## Phase 3.4 observation metadata

Each new Parquet file stores one UTF-8 JSON object in the Arrow schema
metadata under `urbanpulse.observation`. This keeps the data and its
provenance together during atomic replacement. All 24 columns remain intact.

| Fields | Meaning |
| --- | --- |
| `source_dataset_id`, `contract_version` | NYC dataset and Bronze contract |
| `partition_key`, `source_window_start`, `source_window_end` | Selected day, inclusive start and exclusive end |
| `source_publication_marker` | Dataset-level Socrata rowsUpdatedAt in Unix seconds, checked before and after extraction |
| `payload_sha256`, `digest_version` | Ordered source content and its serialization version |
| `row_count`, `is_empty` | Reconciled number of rows and empty-day indicator |
| `dagster_run_id`, `ingested_at_utc` | Execution and extraction start, including for zero-row files |

Dagster records the same information across asset and IO manager metadata.
The [digest implementation](../src/urbanpulse_311/contracts/observation.py)
reproduces Phase 2B's UTF-8 encoding of Python `json.dumps(rows, sort_keys=True)`
with ASCII escaping and default separators. Version 1 uses the 18 projected
source fields including nulls and system timestamps in composite-cursor order.
It excludes execution lineage. Batches of up to 1,000 rows bound the extra
Python allocations. Empty content hashes the two bytes `[]`.

The IO manager rereads the temporary file, recomputes its digest and compares
the complete observation with the expected values before replacing the day.
Reads verify the stored observation against the table and selected partition.
Daily reads require both metadata keys and a verified manifest.

### Empty partitions

A zero count fails by default. Investigate the source, date filter and
publication status first. For a confirmed empty day, obtain explicit
approval and set `empty_approved_for` to that date in the Bronze asset config.
This setting records the operator's intent and does not authenticate approval.
It cannot select the partition. A mismatch fails before API access.

Two zero counts with stable schema and publication are required. No page
requests are made. A nonzero count still requires complete valid pages.
Under the daily lock, an empty result cannot replace a nonempty file.
A verified empty file has the full schema, zero rows and file-level lineage.
A zero-row file without observation metadata fails on read.

## Phase 3.5 backfill policy and concurrency

Bronze uses `BackfillPolicy.multi_run(max_partitions_per_run=1)`. In a
native backfill each date gets its own run, event history and recovery
boundary. Dagster 1.13.35 marks the asset backfill policy parameter as beta.
Verify the policy again when upgrading. Independent dates have no required execution order. A single
execution covering multiple dates is still rejected. Use the backfill
selector for a set of dates rather than a single range execution.

The profile and Bronze use the same `nyc311_api` pool. Its one slot admits
one of these asset steps at a time across runs sharing the instance.
A step waiting for a slot has not begun its extraction deadline. The pool
does not cap requests per minute, limit all worker processes or coordinate
other instances. The resource still handles HTTP backoff. The separate
daily lock protects each target file through publication.

### Persistent setup and verification

The named slot limit lives in Dagster's SQLite event log storage. No
global YAML default is necessary. The PowerShell launcher runs
[initialize_instance.py](../scripts/initialize_instance.py) before starting
services. It initializes a missing limit and checks storage support, pool
granularity and capacity. It stops on a conflicting limit so an operator
can investigate, including when the pool has been intentionally paused.

Before a separately approved live trial, check the same instance used by
the server. In a fresh PowerShell session at the repository root run

```powershell
$env:DAGSTER_HOME = Join-Path $HOME 'urbanpulse_runtime/dagster_home'
uv run --locked --offline dagster instance concurrency get nyc311_api
```

Expect one slot and check for existing activity. Direct launches with a
different home can bypass this protection. The approved local setup used
`dagster instance concurrency set nyc311_api 1`. A two-client probe admitted
the first claim, blocked the second, then admitted it after release. All
probe claims were removed. The launcher helper confirmed the saved limit.

### Recovery exercise

[Offline tests](../tests/test_partition_recovery.py) use a temporary SQLite
instance and mocked HTTP. A simulated Bronze claim held the slot while a
Dagster profile step waited. The profile made its first request after release.

Seven individual synthetic partition runs covered December 11-17, 2024.
On December 14 a positive count followed by an empty page caused a failure.
No output or materialization was left for that day. Only December 14 was
rerun. All seven files then had the expected partition and run IDs. The six
neighboring files retained their full file hashes, including lineage.
The test exercises independent runs. Phase 3.7 separately verified the native daemon backfill.

For an actual failure, inspect the failed run and the latest successful
materialization. Check any existing file's run ID and digest, especially if
a failure happened after replacement. Resolve the cause and select only the
failed partition for recovery. Never remove an active writer's lock.

## Phase 3.6 single live partition

On December 20, 2026 Pacific time, the approved command was
`dg launch --assets nyc311_bronze_requests --partition 2026-12-11`.
The persistent SQLite instance and local data root were selected explicitly.
Run `864576f6-9e41-4d56-a600-35dbca4ccefa` succeeded with one Bronze
materialization. Both the event and the persistent partition index identify
December 11. The local GraphQL API returned 28 materialization metadata
entries and retained both earlier unpartitioned December 11 events.

| Measurement | Result |
| --- | --- |
| Source window | December 11 midnight through December 12 midnight exclusive |
| Counts | 11,212 expected, extracted and stored, all keys unique |
| Pages and HTTP | 12 pages at limit 1,000, 16 attempts, zero retries |
| Extraction / step / run / CLI wall time | 4.875 / 5.7 / 12.233 / 20.672 seconds |
| Arrow table / Snappy file | 4,374,311 / 374,039 bytes |
| Sampled peak worker / process tree RSS | 167.48 / 500.75 MiB |
| Source publication marker | 1797820339 (December 21, 02:32:19 UTC) |

The step includes IO and digest verification. Run duration includes Dagster
overhead. CLI wall time includes process startup and shutdown. psutil sampled
the CLI and descendants approximately every 100 ms. Worker RSS uses the
step PID. Tree RSS sums concurrent samples and can count shared pages more
than once. Sampling can miss short spikes. Arrow bytes were measured on readback.

The old 372,886-byte file was copied and verified before publication at
`$HOME/urbanpulse_runtime/recovery/phase3.6/20261221T024341Z_nyc311_2026-12-11.parquet`.
Backup SHA-256 was `86f9c5c652dbd28666ec20e6192dd0256107fff05a4ee5d087a1760651bf2afa`.
The source publication advanced from 1797733981. All 18 ordered source
fields matched the backup, with zero added, removed or changed keys and
the same Phase 2B payload digest. This is one day across two publications.
Six early closures remained. No schema drift, temporary files or daily
lock remained. The pool had one free slot before and after the run.

## Phase 3.7 native seven-day backfill

On December 20, 2026 Pacific time, Dagster's local GraphQL
`launchPartitionBackfill` mutation selected only `nyc311_bronze_requests`
and seven explicit daily keys. Backfill `lfttltau` reached
`COMPLETED_SUCCESS` in 154.811 seconds. The UI API confirmed seven
successful runs and seven matching partition materializations. Each run's
range start and end tags held the same key.

| December 2026 | Rows | Pages | File bytes | Extract s | Run s | Arrow MiB | Readback peak MiB | Run ID prefix |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 11 | 11,212 | 12 | 374,039 | 5.281 | 12.882 | 4.172 | 144.51 | 9e711d07 |
| 12 | 9,956 | 10 | 333,014 | 4.656 | 12.386 | 3.736 | 143.09 | 5f88d2d7 |
| 13 | 9,541 | 10 | 316,583 | 3.671 | 11.169 | 3.573 | 143.00 | eb722dde |
| 14 | 11,197 | 12 | 356,275 | 4.891 | 12.687 | 4.161 | 144.05 | a0cc210d |
| 15 | 10,634 | 11 | 337,760 | 5.766 | 13.550 | 3.944 | 143.70 | 6ff790a5 |
| 16 | 12,016 | 13 | 363,855 | 5.594 | 13.082 | 4.451 | 144.45 | 5c9ce70c |
| 17 | 11,832 | 12 | 354,499 | 6.032 | 13.469 | 4.361 | 144.80 | 775a96ed |

The sum of extraction times was 35.891 seconds. Backfill duration also
includes queueing, daemon coordination and process overhead. Step start
and success timestamps showed no overlap. Sampling observed at most one
claimed API slot. The pool ended idle. There were 108 HTTP attempts, 80
data pages and no retries.

All daily source counts, events and Snappy files reconciled. All 76,388
keys were distinct across the seven files (2,436,025 bytes total). Each
window, ordering, run ID, publication marker and recalculated source digest
matched. All days shared marker 1797820339. No schema drift was reported.
There were 37 closures before creation and no malformed closure times.
No residual daily locks or temporary files were found.

Before launch, verified copies of December 11 and 12 were saved under
`$HOME/urbanpulse_runtime/recovery/phase3.7/20261221T024805Z/`. All 18
source fields matched their replacements. The other five dates had no
existing output. Current runs preserve successive observations.

**Memory limitation.** The live sampler did not reliably capture step PIDs.
Peak ingestion RSS is unknown. Arrow MiB uses Table.nbytes on readback.
Readback peak is the Windows process peak working set from psutil in a
fresh Python process per file, including imports, IO and digest validation.
These separate measurements cannot establish peak live ingestion memory.
## Phase 3.8 offline review

See the [acceptance review](phase-3-review.md). The December 11 single run
recorded 167.48 MiB. Seven-day readback peaks of 143.00-144.80 MiB
describe separate reader processes. Live backfill peaks remain unknown.

For a future benchmark, first test a synthetic worker that records its PID,
run ID, partition and Windows psutil.Process().memory_info().peak_wset
near step completion. Compare with an independent process monitor and
report missing samples explicitly. Obtain approval before any live rerun.

The [Phase 4.1 comparison](incremental-ingestion-design.md) uses these files
and recovery copies read-only. Daily paths and rerun behavior remain unchanged.

## Phase 4.1 historical extension

December 20, 2026 Pacific. Interpreted two additional weeks as the 14
completed dates immediately preceding the December 11-17 baseline.
All target paths were absent and none had an existing materialization.
Profile run 431f447c-5daa-4cf8-9726-91de2b8e3a8a passed. Native backfill
rbnknqjn completed successfully in 309.744 seconds with 14 independent
runs and no overlapping steps. The one-slot pool was free afterward.

| Date | Rows | Pages | Closures before creation |
|---|---:|---:|---:|
| Nov 27 | 10,623 | 11 | 7 |
| Nov 28 | 9,189 | 10 | 16 |
| Nov 29 | 9,526 | 10 | 7 |
| Nov 30 | 12,336 | 13 | 194 |
| Dec 1 | 12,489 | 13 | 5 |
| Dec 2 | 12,184 | 13 | 8 |
| Dec 3 | 11,475 | 12 | 4 |
| Dec 4 | 11,203 | 12 | 26 |
| Dec 5 | 10,110 | 11 | 2 |
| Dec 6 | 10,055 | 11 | 7 |
| Dec 7 | 12,312 | 13 | 19 |
| Dec 8 | 12,017 | 13 | 9 |
| Dec 9 | 11,691 | 12 | 12 |
| Dec 10 | 11,444 | 12 | 10 |
| Total | 156,654 | 166 | 326 |

The new files used 5,280,728 bytes. The 14 runs recorded 222 HTTP attempts,
zero retries, 78.878 cumulative extraction seconds, no reported schema
drift and zero malformed closure dates. Checked each run's single date,
partition event, IO read, expected count, size, order, key uniqueness,
lineage, marker and recomputed payload digest. Across all 21 files the
digests verified and 233,042 rows had 233,042 distinct keys. Total size
was 7,716,753 bytes. All markers were 1797820339. The original seven
payload digest prefixes matched the offline baseline. No daily file was
replaced. PID-based sampling again lacked reliable step attribution.
No live memory estimate is reported. Validate instrumentation synthetically.
