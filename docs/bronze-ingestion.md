# NYC 311 Bronze ingestion

## Implemented in Phase 2B.1

The [contract](../src/urbanpulse_311/contracts/bronze.py) converts a nonempty
page of decoded records into one Arrow RecordBatch in memory. PyArrow gives
every page the same column types, including columns with only nulls. It can
later write these batches directly to Parquet without a pandas dependency.

### Source schema

The [version 1 baseline](../src/urbanpulse_311/contracts/nyc311_schema.json)
comes from the 44 published business fields in [source analysis](source-analysis.md).
No fresh metadata request was made. Pass the metadata columns to
`inspect_schema`, retain the report, then call `require_compatible()` before
extraction. This is separate from Phase 2A's dataset and key checks.

- Compare API names and types, ignoring colon-prefixed system fields.
  The SHA-256 fingerprint covers the sorted name-to-type mapping.
- Report additions, removals and type changes. Missing or changed types
  among the 16 selected business columns block extraction, even when a
  column can be null on individual rows.
- Only Problem and Problem Detail have recorded display labels. Changes to
  these labels are informational. Other labels have no baseline yet.

### Row contract

All 18 source fields use Arrow strings. Explicitly request the two system fields.
The required values are a nonblank text `unique_key`, an offset-free
`created_date` in the window and a UTC `:updated_at`. Preserve the original
text, including leading zeros and timestamp precision. Missing optional
values become null. Reject non-text values in the projection.

The remaining fields are `closed_date`, `agency`, `agency_name`, `complaint_type`,
`descriptor`, `location_type`, `incident_zip`, `city`, `borough`, `status`,
`due_date`, `resolution_action_updated_date`, `open_data_channel_type`,
`community_board` and `:created_at`. Drop extra fields. Count malformed closure
times and closures before creation separately, preserving the original values.

Each row carries six required lineage columns. Dataset ID, run ID and contract
version are strings. Ingestion time uses a UTC timestamp with microsecond
precision. Window boundaries use date32 because the initial windows cover
whole source calendar days. The start is inclusive and the end exclusive.
No source timezone conversion is assumed.

### Reading the six lineage columns

NYC supplies 18 source fields. UrbanPulse adds these six columns to every
row so it remains traceable after files are combined or moved. The December 11
rerun contained one distinct, non-null value per lineage column across 11,212 rows.

| Column | Verified rerun value | What it tells you |
| --- | --- | --- |
| `_source_dataset_id` | `erm2-nwe9` | Which Socrata dataset supplied the request |
| `_ingested_at_utc` | `2026-12-20T20:19:06.183055Z` | When UrbanPulse started this extraction |
| `_dagster_run_id` | `c45ecef4-0bdd-48c1-8d56-d0539274b7bb` | Which Dagster run wrote the current file |
| `_source_window_start` | `2026-12-11` | First included source date |
| `_source_window_end` | `2026-12-12` | First excluded source date |
| `_contract_version` | `1` | Which Bronze schema and validation rules were used |

For example, a request created at 23:59:58 on December 11 falls within this
window. A request at midnight on December 12 belongs to the following day.
The request's `created_date` and Socrata's `:updated_at` come from the source.
The ingestion timestamp is shared across the run. Use the run ID to find
the materialization and the source key to identify an individual request.

## Phase 2B.2 implemented and tested with simulated HTTP responses

The caller supplies a one-day Lineage window. The first verified live day
is December 11, 2026. The [extractor](../src/urbanpulse_311/extraction/nyc311.py)
uses the initialized Socrata resource. The profile still uses its own small sample.

1. Read metadata, verify the dataset, publication marker and row identifier,
   report drift and require compatible fields.
2. Request `count(*) as n` with both date bounds. Reject more than 50,000
   rows or 100 pages. Zero rows require [date-specific approval](partitions-backfills.md#empty-partitions).
   Page size defaults to 1,000 and can be smaller.
3. Use the same window for every page, ordered by `created_date ASC, unique_key ASC`.
   After the first page, add a strict continuation predicate. For example,
   if the last synthetic request was 0008 at midnight, the next filter is

   ```sql
   created_date >= '2026-12-11T00:00:00'
   AND created_date < '2026-12-12T00:00:00'
   AND (created_date > '2026-12-11T00:00:00'
        OR (created_date = '2026-12-11T00:00:00' AND unique_key > '0008'))
   ```

   The second condition inside the parentheses keeps later keys at the same time.
   Keys stay text. Local comparison assumes source ordering matches Python for
   these identifiers. Check that assumption during the approved live trial.
4. Require the expected number of rows on each page, including the remainder.
   Reject repeated keys, non-increasing cursors and over 128 MiB of Arrow batches.
   The initial count determines when to stop, even for an exact page multiple.
5. Recount the same window and recheck the publication marker and schema.
   Return the Arrow table and diagnostics only if all checks pass. A source
   edit that preserves counts and markers could escape detection. These reads
   do not provide a transactional snapshot.

The resource retries a failed GET with unchanged parameters up to four total
attempts. Retry warnings identify operation, page, failed attempt, reason and
delay without request URLs, tokens or bodies. Results include total attempts,
retries, requested wait time, elapsed time, page and row counts, publication,
schema report and anomaly counts. A failed extraction returns no partial table.
Restart the entire day after resolving the failure.

A cooperative 300-second deadline covers all calls, backoff and conversion.
Each HTTP timeout is capped by remaining time. A slow in-flight operation can
overrun the budget. The extractor rejects late results.

## Phase 2B.3 local Parquet IO manager

[BronzeParquetIOManager](../src/urbanpulse_311/io_managers/parquet.py) is
registered and tested with simulated HTTP. The first two live runs are documented below.
The asset produces an Extraction. The manager owns paths, compression,
publication and reading, so extraction tests require no filesystem.

The manager resolves the root from explicit `data_root`, then the
`URBANPULSE_DATA_ROOT` environment variable, then the home directory default.
For example, in PowerShell the following optional session override reproduces
the default.

```powershell
$env:URBANPULSE_DATA_ROOT = Join-Path $HOME 'urbanpulse_runtime/data'
```

Use a local absolute path outside Git and OneDrive. The manager rejects
Git ancestors, recognizable OneDrive paths and redirected subdirectories.
The relative path for the first verified day is
`bronze/nyc311_requests/2026/12/nyc311_2026-12-11.parquet`.

### Publication and recovery

1. The asset calls `reserve_for_run(day, run_id)` before extraction. Dagster
   releases the reservation during IO manager teardown even after an ordinary
   publication failure. Standalone output handling locks only publication. An exclusive daily
   lock file records the run ID. A competing writer fails immediately.
2. `handle_output` checks the OutputContext run ID, extraction count,
   Arrow schema, mandatory fields and daily lineage. It writes Snappy
   Parquet to a unique temporary file in the target directory.
3. Close and reopen the file. Check row count and compare every decoded
   value with the original table. Only then use `os.replace` to publish.
   Readers see the previous or new complete file on a local filesystem
   supporting atomic replacement. Reruns replace the day without appending.
   A Windows sharing violation can block replacement. Close the other
   reader and retry. Ordinary failures clean up the writer's own temporary file.
4. Report path, file size, row count and compression via OutputContext.
   Replacement and Dagster event recording are separate operations.
   A failure after replacement can leave valid data with a failed run.
   Check the file's run ID, window and count against run history before
   deciding to rerun. Atomic replacement does not guarantee power-loss durability.
5. After a hard stop, inspect the lock's run ID and confirm no writer is
   active before manually removing that stale lock or abandoned temporary
   files. Never infer that a lock is safe to delete from age alone.

### Reading

The [partition-aware IO manager](partitions-backfills.md#phase-33-partition-aware-parquet-io)
loads an Arrow table for the single upstream Bronze day selected by Dagster.
Manual dates no longer select files. Missing or multiple keys fail before
file access. Stored schema, window lineage and creation dates must match.

## Registered asset after Phase 3.2

The component registers `nyc311_bronze_requests` in group `bronze` with
`deps=[nyc311_source_profile]`. This edge orders the two assets without
passing profile data into Bronze. When both are selected together a failed
profile blocks Bronze. Bronze can also run independently for one selected
[daily partition](partitions-backfills.md). Remove `source_date` from Bronze run config.
The usual optional asset configuration is

```yaml
ops:
  nyc311_bronze_requests:
    config:
      page_size: 1000
```

The asset receives the shared Socrata resource. It returns a Dagster Output
containing the validated extraction for the named IO manager. The asset
reports window, source publication, schema fingerprint and drift, expected
and actual rows, pages, timing, HTTP attempts and retries, wait duration
and closure anomalies. HTTP metrics cover Bronze only. The IO manager adds
file metadata to the same materialization. Asset retries are disabled.

The in-process integration tests use the registered component, simulated
HTTP responses and a temporary data root. They check lock ownership during
requests and replacement, successful output, failed extraction and write
cleanup, a failed profile and a Bronze-only selection.

## Phase 2B.5 live trial on December 20, 2026

This historical command predates mandatory partition selection. Both runs selected the profile and Bronze via `uv run --locked --offline dg launch --assets "nyc311_source_profile,nyc311_bronze_requests"`.
The uv offline flag applies to dependency resolution. The resource performed live HTTPS reads.

| Run | Dagster ID | Extraction seconds | Bronze attempts | File bytes |
| --- | --- | ---: | ---: | ---: |
| Initial | 0027290a-d2cf-4c71-afe7-398d591eaeda | 7.063 | 16 | 372886 |
| Rerun | c45ecef4-0bdd-48c1-8d56-d0539274b7bb | 6.266 | 16 | 372886 |

The bounded preflight count and both pairs of window counts matched 11,212
unique keys across 12 pages per run. Both profiles were HEALTHY. The second
profile recovered from a metadata connection timeout after a 2.093-second
retry delay. Bronze required no retries. Both used publication 1797733981.

After each run the IO manager loaded one Snappy file. Checks verified schema,
run lineage, key uniqueness, composite order, creation times from 00:00:00
through 23:59:58 on December 11, and UTC system update timestamps. No temporary
files or daily lock remained. Dagster's local GraphQL API returned both
materializations with 21 metadata entries each.

The SHA-256 digest of the ordered 18 source fields serialized with Python
`json.dumps(rows, sort_keys=True).encode()` matched on both reads:
`466e7f5b4417e671a1787eb2dfc11f17b909387030b0059674cf0d901441a5c8`.
Run-specific lineage was excluded. This supports repeatability within one
publication. Changes across publications remain untested.

Six closures preceded creation and were preserved. No malformed closure times
were reported. No business columns were added, removed or retyped. The API
labels Problem (formerly Complaint Type) and Problem Detail (formerly Descriptor)
differed from the abbreviated baseline. This alone does not establish a rename.
Phase 2B.6 aligned the baseline with the observed labels. The selected fields,
types and validation rules are unchanged, so contract version 1 still applies.

## Phase 3.4 observation metadata

New files retain the original 24 columns and add a JSON observation in
the Parquet schema metadata. The [observation contract](partitions-backfills.md#phase-34-observation-metadata)
describes the payload digest, publication marker, legacy reads and empty-day
safeguards. The IO manager verifies this metadata before publication.

## Memory

During conversion the decoded page, projected dictionaries and Arrow buffers
coexist. Retaining batches increases memory with total rows. Arrow byte counts
exclude Python objects. For larger windows, stream batches to a temporary
Parquet file and validate it before atomic publication outside the repository.
Full readback currently adds a second decoded table during verification.
For larger backfills also verify incrementally to bound peak memory.
