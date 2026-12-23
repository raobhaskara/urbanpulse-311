# NYC 311 incremental ingestion design

December 21, 2026 Pacific | Dataset `erm2-nwe9`. Phase 4.3 SQLite checkpoint
tested offline. Phases 4.4 and 4.5 implement extraction and incremental publication with synthetic validation.
The project owner reports mentor acceptance of Phase 3.

## Accepted change detection decision

Approved December 20, 2026. This decision sets the roles of the three
signals. See 4.3 for the approved source-driven watermark.

1. Use Socrata :updated_at to find candidate changes. Page by
   (:updated_at, unique_key) so tied timestamps are safe to traverse.
   A previously seen timestamp alone cannot justify skipping a batch.
2. Identify requests by exact text unique_key within erm2-nwe9. A key
   missing from retained history is newly observed. The 21-day baseline
   cannot establish when that key first existed at the source.
3. For an existing key, compare the incoming business-field hash to the
   prior accepted state for the same key and hash version. A different
   hash indicates a change in the selected business fields. An identical
   hash means no observed business change, even if :updated_at advanced.
   Preserve both observations in Bronze. Apply insert or update decisions
   only to derived state. Replays must not overwrite newer state.

Keep this row-level hash distinct from the ordered Bronze payload digest.
Exclude platform timestamps and ingestion lineage. Version the field list
and serialization, preserve null versus empty values and recompute a common
version before comparing across schema changes. Reconcile conflicting
observations with equal or regressing timestamps. Absence from a poll
does not establish deletion. Source coverage still needs validation.

## 1. What the files establish

The [source study](source-analysis.md) describes the API. The
[Bronze contract](bronze-ingestion.md) defines the projection. The
[partition guide](partitions-backfills.md) records the runs and recovery paths.
The [Phase 3 review](phase-3-review.md) lists unresolved risks.

Read-only method. Read all seven current files and three recovery files with
PyArrow. Check the 24-column schema and key uniqueness per file. Recompute
payload digest v1 over the ordered 18 source columns and check all eight
embedded digests. For the two older files without embedded observations,
join the row run ID to the Bronze materialization in local Dagster history.
Read its source_publication value. Keep that provenance separate from the
file itself. Never infer publication from file modification or ingestion time.

| Publication | UTC rowsUpdatedAt | Evidence |
|---|---|---|
| A, 1797733981 | Dec 20 02:33:01 | Dec 11 Phase 3.6 recovery copy, run c45ecef4, and Dec 12 Phase 3.7 recovery copy, run 62d4107a. Both markers from events. |
| B, 1797820339 | Dec 21 02:32:19 | All current files plus the Dec 11 Phase 3.7 recovery copy, run 864576f6. Embedded markers. |

| December 2026 creation day | Current rows | Distinct update times | Largest tie | Payload SHA-256 prefix |
|---|---:|---:|---:|---|
| 11 | 11,212 | 5 | 5,912 | 466e7f5b44 |
| 12 | 9,956 | 3 | 5,493 | f9805954aa |
| 13 | 9,541 | 1 | 9,541 | 04cfaf912c |
| 14 | 11,197 | 2 | 11,196 | cc076150b1 |
| 15 | 10,634 | 3 | 10,630 | 49b5b526b4 |
| 16 | 12,016 | 5 | 12,010 | 14861a50bd |
| 17 | 11,832 | 5 | 11,767 | 4ad1b181d6 |

Compare by text unique_key using exact nullable values for the 16 business
columns, then compare :created_at and :updated_at separately. Exclude the
six lineage columns. The two December 11 copies at B agree and count once.

| A to B | Matched | Added | Missing | Business changes | :created_at changes | :updated_at changes |
|---|---:|---:|---:|---:|---:|---:|
| Dec 11 | 11,212 | 0 | 0 | 0 | 0 | 0 |
| Dec 12 | 9,956 | 0 | 0 | 0 | 0 | 0 |

The corresponding payload digests match across A and B. December 13-17
lack an earlier local observation. No changed pair exists to test timestamp
advancement. The denominator for that test is zero. This comparison cannot
exclude changes outside the projection or intermediate changes that reverted.

Across B, 76,388 distinct keys have 16 distinct update instants. Twelve
instants cover 76,384 rows in ties. One instant, 2026-12-20T02:31:04.695Z,
covers 63,305 rows. A page of 1,000 can end many times inside one tie.
The latest update in these seven files is 2026-12-20T02:33:09.357Z,
8.357 seconds after marker A. Even the December 12 copy at A already
contains 02:33:05.190Z, 4.190 seconds after its own marker. B is 23h59m18s after A. Neither interval
measures time to visibility. A dataset marker is unsafe as a row cutoff.

## 2. Interpretation and open questions

[Socrata system fields](https://dev.socrata.com/docs/system-fields.html)
defines :updated_at as the platform record's last update. Select it explicitly.
Socrata documents that a full dataset replacement can refresh every row's
update time. This is a possible explanation for large batches and has not
been established for NYC 311. Stop on abnormal volume and investigate.
Keep the original UTC string and parse for ordering. Agency action time,
service creation time, publication time and collector time answer different
questions. The source study saw a larger dataset-wide tie of 111,361 and
2020 requests with activity in 2026. It also saw 39 platform updates well
after closure in a September cohort. These are prior observations. They
prove neither a particular correction nor delayed initial arrival.

API polling sees currently visible versions. Transaction-log CDC can expose
ordered committed operations, including deletes when configured. This API
provides no demonstrated equivalent log position, tombstone stream or
snapshot isolation across pages. Even perfect paging can miss intermediate
states. Define success as reproducible observations with measured coverage.

## 3. First approved source check and follow-up protocol

On December 21, 2026 UTC (December 20 Pacific), the pooled metadata probe
returned marker B again in one attempt. Column 623546861 still identified
unique_key. The unchanged-marker rule stopped the probe before the 60-key,
five-minute and cursor queries. It returned no request rows. This is an
inconclusive change test. A separate pre-backfill profile passed with 44
business columns in run 431f447c-5daa-4cf8-9726-91de2b8e3a8a.

### Expanded baseline from the separately approved historical backfill

The [14-day extension](partitions-backfills.md#phase-41-historical-extension)
added November 27 through December 10 immediately before the original week.
All 21 days share B. There are 233,042 distinct requests, 49 update instants
and 64,511 rows at 2026-12-20T02:31:04.695Z. The original seven-day
statistics above remain scoped to December 11-17. The extra dates broaden
the baseline without increasing the 21,168 cross-publication pairs.
All update-time coverage and delay assumptions remain provisional.

### Recent INSERT timestamp investigation

On December 21 UTC (December 20 Pacific), six HTTP attempts with zero
retries returned marker 1797820339 before and after the four data queries.
Used the Socrata resource directly to bypass Bronze's required-field check.

- Ordered by :created_at DESC, unique_key DESC, the newest 20 all had
  :updated_at exactly 84.003 seconds later.
- Within the half-open UTC :created_at interval [2026-12-20, 2026-12-22),
  separate IS NULL and equality filters on :updated_at returned zero rows
  each (limit 10). Equality compared the two system timestamps.
- In that interval, the first 180 by the same order all had a positive
  84.003-second gap. Samples overlap. The query was not a census of gaps.
- Key 71538833 had service creation 2026-12-20 00:42:44 (offset unknown),
  platform creation 2026-12-21T02:31:04.783Z and platform update
  2026-12-21T02:32:28.786Z, 9.786 seconds after the reported marker.

The repeated interval suggests a shared publishing step. These reads cannot
reveal the value at the instant of insertion or prove an agency edit.
Use first-seen key membership for new-to-us classification. Avoid filtering
for null or matching timestamps to find inserts. A new publication is still
needed for the same-key change test.

### Proposed follow-up after a newer publication

For each of two distinct newer markers, approve one bounded session at a
time. Use the existing API pool and retry owner. Cap each session at 12 HTTP
attempts including retries, 500 returned data rows (reserve the full page
limit before each attempt) and 120 seconds. Stop on
any cap. No full-table count. Use the same 18 fields as Bronze.

1. Read dataset metadata before and after. Record UTC request times, schema,
   identifier and rowsUpdatedAt. If unchanged from the baseline, defer.
   Discard comparisons spanning a marker change within a session.
2. Freeze 60 local text keys from B, 10 per creation day Dec 11-16, favor
   open and closed examples where available, then fill in key order.
   Query three fixed groups of 20 with unique_key IN (...) and limit 20.
   Filtering by key alone catches changes to creation dates. Repeat missing
   keys separately before classifying them as unresolved.
3. Compare a fixed five-minute creation interval starting Dec 17 midnight
   against B, ordered by created_date and key, limit 101. Treat saturation
   above 100 as incomplete. Check new keys against all B days for moves.
   An earlier creation date first seen later is a late-arrival candidate.
4. Page twice at limit 50 in a fixed UTC update hour around the observed
   batch. Repeat from the same lower bound at limit 100 as a control.
   Check exact ordered pairs, tie continuation and both boundaries.
5. Record counts for changed business fields with later, equal or earlier
   update time, unchanged fields with new platform time, additions, moves,
   nulls and disappearances. Compare original values and canonical hashes.
   Track first-seen UTC minus update time as observed age including polling
   delay. Bound visibility between last absence and first presence only
   for complete comparable reads. Seek publisher confirmation of timezone.

Retain any approved samples outside Git with provenance and report aggregates.
If no business change occurs, keep validation open. A changed value with a
flat or regressing timestamp rules out timestamp-only coverage. Escalate
to repeated snapshot comparison. Even all-positive samples require repair scans.

## 4. Proposed decisions for approval

### 4.2 Preserve observations before enabling updates

See [daily Bronze storage](immutable-bronze.md) for the publication and recovery protocol.

### 4.3 Separate durable progress from page position

Prefer an application-owned SQLite file under `control/nyc311.sqlite`
outside DAGSTER_HOME. JSON plus atomic rename is simple for one pointer
but leaves history, locking and conflict checks to application code.
Manifest-only reconstruction is useful for audit but ambiguous across
overlaps and replays. SQLite supplies local transactions and uniqueness.
Use a single host, full synchronous durability, short transactions, bounded
lock waits and verified backups. Never edit Dagster tables.

**Approved December 21.** The [checkpoint](../src/urbanpulse_311/storage/checkpoints.py)
stores one NYC 311 stream per runtime data root. The latest row in
`control/nyc311.sqlite` table `incremental_commits` is the checkpoint.
First scan starts at an explicit UTC floor F. Subsequent scans begin at
max(F, W minus the configured lookback), inclusive. With the default 60
minutes and W = 09:47 UTC, restart at 08:47 UTC unless F is later.
W is the greatest successfully published source timestamp observed so far.
It gives no guarantee of complete coverage. Both the trial and subsequent fresh main load used December 15, 2026 UTC.

The publisher verifies a complete nonempty incremental observation
before calling commit_verified with its UUID, manifest digest and maximum
UTC :updated_at across all pages. SQLite records these together with the
plan and max(previous W, source maximum) in one transaction. Empty reads
and incomplete runs make no call. An overlap-only publication can create
a receipt without increasing W. Exact retries are harmless. A stale
generation or changed identity fails. See the Phase 4.7 live results below.

### 4.4 Source-driven scan

The [engine](../src/urbanpulse_311/extraction/incremental.py) accepts the
checkpoint plan and a staging callback. It sends the 18 projected fields
as Arrow record batches, preserving source strings. The result contains
the largest observed UTC instant (None for an empty scan), publication
marker, schema diagnostics, row and data-page totals, Arrow bytes, duration
and HTTP retry metrics. An overlap-only maximum may be below W. Only
the checkpoint applies max(previous W, source maximum).

Defaults are 1,000 rows per request, 1,000 data pages, one million rows,
512 MiB cumulative Arrow payload and a cooperative 300-second deadline.
The terminal empty page is outside the data-page count. Memory includes
a set of every key seen plus page buffers. The payload limit does not
bound process memory. Publication marker or schema fingerprint changes,
duplicate keys, invalid timestamps and cursor regressions fail the scan.
The caller must discard all staged pages on any exception. No part of
this engine commits a checkpoint or promotes a file. Live timestamp
format, server text ordering and late visibility still need validation.

No upper timestamp filter. Keep the inclusive start on every page.
Omit the second predicate on page one. Use validated UTC literals and
escaped text keys for the last validated pair (t,k).

```sql
$where=:updated_at >= 'start'
  AND (:updated_at > 't' OR (:updated_at = 't' AND unique_key > 'k'))
$order=:updated_at ASC, unique_key ASC
$limit=1000
```

Stream to staging until a successful empty page, even after a short page.
Validate ordering, timestamps, schema, source health and cursor progression.
Enforce a total deadline and resource budgets. On exhaustion discard the
incomplete attempt and hold W. A moving source may outrun the reader or
expose changes behind the cursor. Reconcile late changes beyond the overlap.
Daily backfills retain their existing creation-date windows.

### Publication check

Use the publication marker from the most recent verified SQLite-backed
manifest. Compare it with rowsUpdatedAt after checking the source schema
and identifier. Matching marker, schema fingerprint and overlap allow a
metadata-only run within 24 hours of publication. The age uses local
ingestion time in UTC. Skips do not reset the clock. Recovery takes
precedence. Expiry and force_refresh repeat the normal overlap scan on
launch. Late changes outside the overlap still require reconciliation.
See the [manual controls](partitions-backfills.md#manual-incremental-bronze).

### 4.5 Dagster boundary

The unpartitioned [nyc311_bronze_incremental](../src/urbanpulse_311/assets/bronze_incremental.py)
asset uses the profile dependency, nyc311_api pool and Socrata HTTP retries.
It resolves the shared data root through bronze_parquet. Incremental
and daily observations share the same configured root.
The [publisher](../src/urbanpulse_311/storage/incremental.py) owns the
handoff to SQLite before Dagster records success.

1. Acquire the exclusive writer lock in bronze/erm2-nwe9/incremental.
   Recover pending.json first. A recovery run ends after completing that
   observation. Launch again for fresh data.
2. Load the checkpoint. Write one Parquet row group per page to temporary
   storage. A successful empty scan reports zero rows and retains W without
   publishing a directory or receipt.
3. Verify the closed part against the schema, row count, page count,
   last update timestamp and file digest. Write the manifest with the
   extraction plan, publication marker, source maximum and HTTP metrics.
   Seal its digest in pending.json after staging the complete .ready folder.
4. Rename the folder to the original Dagster run UUID on the same volume.
   Recheck the files and commit that UUID, digest and progress in one
   SQLite transaction. Remove pending.json on success. Only committed
   ledger entries are eligible for future Silver discovery.
5. On retry, a matching pending operation can complete without HTTP even
   if SQLite already committed. A checksum mismatch blocks progress.
   A hard kill may leave a writer.lock or an unreferenced staging folder.
   Verify ownership and inspect these manually. Never promote orphan files.

Run metadata includes scan start, old and new watermark, observed maximum,
counts, file size, retry metrics, schema report and scan duration. Ties count
each row after the first with the same timestamp, including across pages.
Recovery reports the original scan metrics. Cross-store atomicity and
complete source visibility are not guaranteed.

### 4.6 DuckDB Silver current state

**Accepted scope.** Phase 4 includes one unpartitioned Silver asset.
Phase 7 covers dbt, dimensional models and reporting. The [asset](../src/urbanpulse_311/assets/silver_requests.py)
and [transaction code](../src/urbanpulse_311/storage/silver.py) implement
daily loading and the common batch interface. The incremental reader consumes verified ledger entries from Phase 4.5.
The original development files were deleted. Historical Dagster events
cannot supply Parquet rows. The [live historical baseline](partitions-backfills.md#live-90-day-validation) reconciled 990,804 requests across 90 days. December 20 coverage remains provisional. Silver receipts track applied observations independently of incremental extraction progress.

**Bootstrap.** Use the [90-day or monthly backfill](partitions-backfills.md#initial-90-days-and-later-months) to include one Silver run after the selected daily runs. For catch-up, materialize nyc311_silver_requests_current by itself
against a data root with at least one promoted
daily observation or committed incremental observation. The first run sees an empty receipt table. Subsequent
runs still discover days, including older backfills. Daily eligibility is one
current pointer per available creation day, excluding staging, unpromoted
replays and superseded snapshots. This is current state, not an audit of
every historical version. Simultaneous Bronze promotion after discovery
can be picked up on the next run. Use a single Silver writer per local file.

**Location.** Under the same configured data root, silver/nyc311.duckdb
holds silver_311_current and silver_processed_observations. Selecting
Silver alone issues no source queries. Missing eligible inputs fail before database creation. Do not switch active storage
until separately approved.

**Processing.** Check observation UUID, kind and manifest SHA-256 against
the receipt table before opening a new part. Reject mismatched reuse.
For pending daily observations, pin the ID and verify the seal, manifest,
Parquet and daily contract. After daily observations, consume incremental
commits in generation order. The read-only SQLite query creates no control
file and needs no floor configuration. Validate continuity, overlap and
watermark arithmetic. For each pending entry bind its UUID, digest, floor,
predecessor, scan start and maximum to the verified manifest and Parquet.
Files absent from the ledger are ineligible. A commitment after discovery
is picked up on the next run. Silver loads one whole observation at a time
and stages its source projection from Arrow. Large observations can require
more memory than the streaming extractor.
A primary key on text unique_key preserves leading zeros. Each input must
have one row per key. Duplicate keys in one observation fail validation.
Compare source_updated_at as UTC. Business hash v1 is SHA-256 of canonical
JSON for the 15 projected non-key business fields. Null and empty string
are distinct. Exclude system timestamps and ingestion lineage.

| Incoming version | Action |
|---|---|
| Unseen key | Insert current row |
| Newer, different hash | Update business values and lineage |
| Newer, same hash | Refresh source metadata and lineage |
| Older | Count stale and preserve current |
| Same instant and hash | Count unchanged |
| Same instant and different hash, or incompatible hash version | Fail observation for investigation |

Commit current rows and one success receipt together per observation.
Receipts include the manifest identity, input type, counts by action,
processing time and Dagster run ID. A failure leaves this observation
pending. Earlier commits survive and the next execution skips them.
A replay with the same ID and digest does not apply twice. Absence never
deletes an SR. Bronze watermarks track source coverage separately.

**Example and remaining work.** The [offline tests](../tests/test_silver.py)
load request 1001 from Dec 7, apply a synthetic Dec 20 update to Closed,
then replay an older version. Silver retains Closed in a single current
row with the original creation date. Both Bronze dependencies feed the
same transaction function. The combined offline run selects incremental
Bronze and Silver, leaving daily extraction unselected. Never infer coverage from
the maximum timestamp in Silver.

### 4.7 Live incremental validation

On December 21, 2026, the persistent Dagster instance ran live NYC reads
with an isolated data root at `~/urbanpulse_runtime/validation_47_20261221`.
DBeaver initially held the main database. All 450 copied Bronze files
matched their original SHA-256 digests. Rebuilding Silver from these files
(run `a4274822-d5d5-4a7a-b4d6-7ddb50875c99`) produced 990,804 distinct
keys and 90 receipts. After the lock cleared, all baseline keys, hashes,
source update instants and observation IDs matched the main database.
At trial time the main runtime had no incremental checkpoint. Dagster history
includes the trial. Use the correct data root when interpreting the UI.

Profile `84cf01f0-393f-43a6-a140-46acf30b518e` passed with 44 fields.
Each combined run selected incremental Bronze and Silver via dg launch
with immutable storage and 1,000-row pages. The trial used the design's
December 15 UTC example floor. Both scans returned publication 1797820339.

| Measurement | Initial scan | Overlap scan |
| --- | ---: | ---: |
| Dagster run | b7e807dd-c276-4466-b251-c7ebe41805d0 | 564f9e53-c439-454a-b60b-88338360d324 |
| Start UTC | Dec 15 00:00 | Dec 21 01:32:28.786 |
| Deadline seconds | 600 | 300 |
| Distinct keys | 203,023 | 123,597 |
| Distinct update instants | 18 | 4 |
| Data pages / HTTP attempts / retries | 204 / 207 / 0 | 124 / 127 / 0 |
| Parquet bytes | 5,918,091 | 3,568,878 |
| Scan seconds / Silver step seconds | 167.28 / 6.21 | 95.94 / 4.21 |
| Bronze worker PID / peak MiB | 8108 / 192.2 | 10432 / 178.8 |
| Silver worker PID / peak MiB | 16008 / 619.3 | 28872 / 487.4 |
| Silver inserted / unchanged | 18,501 / 184,522 | 0 / 123,597 |

A separate filtered NYC count and maximum matched the first scan. All
18,501 inserts predated September 22, the earliest daily partition.
The earliest creation was January 1, 2020. All business values, hashes
and system timestamps matched Silver. Zero baseline rows changed.
Silver-only replay `14ad7920-5779-4967-ae8c-e5c023936668` skipped 91
receipts and read zero payload rows. The second live scan matched the
entire overlapping subset of the first. The watermark remained
2026-12-21T02:32:28.786Z across both commits. Final Silver had 1,009,305
distinct requests, unchanged table checksum and 92 receipts. The API
pool ended with one slot, zero active and zero pending.

Worker peaks are observed Windows working sets from psutil polling at
250 ms with peak_wset where available. A synthetic 64 MiB allocation
produced a 78 MiB worker peak before the trial. Short peaks may be missed.
Original Phase 3 backfill worker peaks remain unknown.

**Limits.** The unchanged publication still contained just 801 December 20
requests through 02:46:13. No newer business version was observed for
existing keys. A new publication is needed to test live updates and late
arrivals. Repeating the same watermark incurs 124 data pages in this sample.
Failure injection remains synthetic. A subsequent [fresh main run](partitions-backfills.md#incremental-only-development-reset) started without daily history.

### Recovery and reconciliation

1. Reserve the operation and plan before extraction. Restart incomplete
   reads from the saved start. Keep the page cursor local to the attempt.
2. Commit the verified observation using the Phase 4.3 transaction.
3. If publication succeeds but SQLite fails, block new work for the stream.
   Find the prepared ID, reopen and verify all hashes, scan start, source maximum and predecessor,
   then retry just the transaction. On uncertain commit read the ledger first.
   An already committed matching operation is a no-op. Stop on mismatch,
   missing committed files or stale generation. Restore verified backups and
   reconcile manifest chains before resuming. Never jump to the latest file.
4. If Dagster event recording fails after commit, retry using the operation
   ID and return the existing evidence without advancing again. A deliberate
   historical replay uses a separate ID and never moves production W.

Preserve repeated raw observations. In a derived comparison index, identify
exact repeats by dataset, text key, update instant and canonical source hash.
Compare a separate versioned business hash excluding platform and lineage
fields, preserving null versus empty. Flag same-time conflicting values
and backward times for review. Retain transitions including A to B to A.
Compare recent creation cohorts and rotating older days with independent
complete reads. For missing keys probe globally by key across publications,
check date moves and source scope, then flag possible deletion. Never delete
history or infer a tombstone from an absent update. Replay affected ranges
and widen coverage after verified misses.

## 5. Approval and test gates

All tests below are proposed. Use synthetic fixtures, mocked HTTP and
temporary storage before any separately authorized live work.

| Phase | Unit cases | Integration exercise | Acceptance gate |
|---|---|---|---|
| 4.1 | Nulls, changed fields, equal and backward times | Compare fixed cohorts across distinct markers | Report every category and unknowns. Require actual changed pairs to evaluate timestamp sensitivity. |
| 4.2 | Reject invalid metadata, path escape, corrupt parts | Import 24 copies twice, interrupt publication and restore old reader | 24 distinct observations, original hashes unchanged, no partial reads or duplicate imports |
| 4.3 | UTC floor, overlap and generation conflicts | Two writers, SQLite restart and backup restore | One winner, monotonic W and idempotent receipt |
| 4.4 | Ties beyond a page, empty terminal page, empty and late rows | Mock marker changes, retry exhaustion, short reads and deadline | Exact expected keys, bounded calls, failures never advance W |
| 4.5 | Config and metadata, offline registry smoke test | Materialize with injected fakes and existing daily asset tests | One operation per request, correct pool, existing assets intact |
| 4.6 | Key, time, hash, replay and conflicts | Daily load, synthetic changes, receipt rollback and late backfill | One row per key, atomic receipt, verified incremental reader still pending |
| 4.7 | Replay identity, conflicts, moves and missing keys | Crash before and after manifest, SQLite and event boundaries | One committed result, stable history, independent rerun and repair |
| 4.7 live | Validate memory sampler on synthetic worker | Separately approved small live windows, replay and independent comparison | Explain discrepancies, measure peak worker RSS, elapsed time, retries and lag. Block expansion on unexplained gaps. |

Carry forward the unconfirmed New York source timezone and DST ambiguity,
363 closures before creation across 21 days, Windows compute log and shutdown limitations,
beta backfill policy and missing live backfill memory peaks. Record worker
PID and run ID with peak working set before exit. Reader memory is separate.
