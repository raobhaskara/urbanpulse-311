# Phase 3: Daily partitions and historical backfills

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
Launching makes real API calls and may replace the existing day. Live trials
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

For key `2026-12-11`, both operations resolve the same relative path:
`bronze/nyc311_requests/2026/12/nyc311_2026-12-11.parquet`.
No path migration is required. A successful read does not create a
materialization event for a legacy file. Existing files still require
approved rematerialization to establish native partition history.

A downstream execution date can differ from its input date. The
[offline integration test](../tests/test_parquet_io_manager.py) defines a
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
Nonempty files without this key are treated as legacy files. The reader
cannot distinguish legacy data from a file whose entire metadata key was
removed. The digest detects content differences, not deliberate replacement
of both data and metadata. A new publication may leave this day's data
unchanged. Matching hashes cannot establish source completeness.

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
existing output. Retain the backups. Future immutable observations will
require versioned storage to preserve source payloads across reruns.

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
