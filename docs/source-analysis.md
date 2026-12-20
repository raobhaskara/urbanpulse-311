# NYC 311 source analysis

**Exploration only · 2026-12-19 Pacific time, 04:58–05:00 and 05:28–05:31 UTC on December 20 (query starts).** These are separate live reads, not an atomic snapshot. No ingestion code or raw dataset is included.

**Decision for review.** Use the text key `unique_key` for one current row per request. Use creation dates for history and investigate Socrata update times for changes. A creation-only cursor misses old requests. Keep reconciliation in scope even if update polling works.

## 1. Identify the source

[NYC dataset preview](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2020-to-Present/erm2-nwe9/data_preview) · [NYC change notice](https://opendata.cityofnewyork.us/311-service-requests-from-2010-to-present-updates/)

NYC Open Data publishes agency-directed service requests, a subset of 311 contacts. The Office of Technology and Innovation lists an automated daily refresh. Earlier years (2010–2019) are a separate archive. The dataset identifier is **erm2-nwe9**.

Socrata Open Data API (SODA) exposes the table over HTTPS. SoQL is the SQL-like language the server uses to filter, group and sort it. The resource path identifies the table. Public GET requests used the following endpoints on `https://data.cityofnewyork.us`.

| Path | Use |
| --- | --- |
| [Metadata](https://data.cityofnewyork.us/api/views/erm2-nwe9.json) | GET `/api/views/erm2-nwe9.json` for schema, publisher and freshness |
| [JSON sample](https://data.cityofnewyork.us/resource/erm2-nwe9.json?$select=unique_key,created_date,closed_date,agency,status,borough&$order=created_date%20DESC,unique_key%20DESC&$limit=3) | GET `/resource/erm2-nwe9.json` for all data queries below |
| [CSV alternative](https://data.cityofnewyork.us/resource/erm2-nwe9.csv?$select=unique_key&$limit=3) | Same resource with CSV formatting, untested here |

### Read metadata first

The metadata request needs no SoQL. Inspect `columns[].fieldName` and `dataTypeName` for the API schema. Match `rowIdentifierColumnId` to column ID 623546861, which resolves to `unique_key`. The dataset-level `rowsUpdatedAt` was 2026-12-20 02:33:01 UTC. This is a publication signal for the whole table.

**Observed schema.** 48 entries, including 44 business columns and four computed geographic region numbers. The portal labels Problem and Problem Detail correspond to `complaint_type` and `descriptor`. Bind to API field names. The publisher warns that category values can evolve.

| Metadata type | Fields |
| --- | --- |
| text — identifiers, categories and workflow | unique_key, agency, agency_name, complaint_type, descriptor, descriptor_2, location_type, facility_type, status, resolution_description, open_data_channel_type |
| text — geography | incident_zip, incident_address, street_name, cross_street_1, cross_street_2, intersection_street_1, intersection_street_2, address_type, city, landmark, community_board, council_district, police_precinct, bbl, borough |
| text — specialized context | park_facility_name, park_borough, vehicle_type, taxi_company_borough, taxi_pick_up_location, bridge_highway_name, bridge_highway_direction, road_ramp, bridge_highway_segment |
| calendar_date | created_date, closed_date, due_date, resolution_action_updated_date |
| number | x_coordinate_state_plane, y_coordinate_state_plane, latitude, longitude |
| point | location |
| computed number | Four `:@computed_region_*` fields excluded from the proposed contract |

## 2. Inspect three records

Each query block lists decoded GET parameters, one per line. URL-encode each value and join pairs with `&`. In PowerShell, use single quotes for literal URLs so `$select` and similar names survive. [SoQL reference](https://dev.socrata.com/docs/queries/)

```text
$select=unique_key,created_date,closed_date,agency,status,borough
$order=created_date DESC,unique_key DESC
$limit=3
```

Select only six fields to inspect the wire format without addresses or free text. Sort newest first and cap the response at three. All three were In Progress on 2026-12-19. All omitted `closed_date` in JSON.

| Key | Creation time as supplied | Agency | Borough |
| --- | --- | --- | --- |
| 71521413 | 02:06:21 | NYPD | BROOKLYN |
| 71519202 | 02:05:42 | HPD | MANHATTAN |
| 71528758 | 02:05:13 | NYPD | MANHATTAN |

## 3. Measure coverage and challenge the key

Run each line as a separate aggregate to return a single summary row. The first measures history. The second checks completeness and uniqueness. The third catches whitespace-only IDs that a non-null count would miss.

```text
$select=count(*) as rows,min(created_date) as earliest,max(created_date) as latest
$select=count(*) as n,count(unique_key) as keys,count(distinct unique_key) as distinct_keys,count(created_date) as dates
$select=count(*) as n&$where=trim(unique_key) = ''
```

**Observed:** 23,545,271 rows. Creation dates span 2020-01-01 00:00:00 through 2026-12-19 02:06:21, without timezone offsets. All four counts in the second query equal 23,545,271. Zero trimmed blanks. The first distinct-count attempt exceeded a 45-second client timeout. A longer read timeout succeeded. Even one-row answers can be expensive.

```text
$select=unique_key,count(*) as n
$group=unique_key
$having=count(*) > 1
$limit=1
```

Group by key and ask for one counterexample. The empty result independently supports uniqueness at observation time. Future stability across refreshes still needs monitoring. Numeric-looking IDs are text.

## 4. Estimate daily volume

Use a half-open seven-day window ending before December 18 so the latest partial day and its immediate predecessor cannot bias the comparison. In later examples, **W** means the entire creation predicate below. Substitute it before sending.

```text
$select=date_trunc_ymd(created_date) as day,count(*) as n
$where=created_date >= '2026-12-11T00:00:00' AND created_date < '2026-12-18T00:00:00'
$group=date_trunc_ymd(created_date)
$order=date_trunc_ymd(created_date)
```

Truncate creation times to calendar days, count each group and sort chronologically.

| December 2026 | 11 | 12 | 13 | 14 | 15 | 16 | 17 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Requests | 11,212 | 9,956 | 9,541 | 11,197 | 10,634 | 12,016 | 11,832 |

**76,388 total, 10,913 per day on average** (rounded). These counts measure requests created, not changes published per day. A week cannot establish seasonal thresholds or final completeness. Late arrivals can revise counts.

## 5. Page without losing ties

[Ordering](https://dev.socrata.com/docs/queries/order.html) · [Limits](https://dev.socrata.com/docs/queries/limit.html) · [Offsets](https://dev.socrata.com/docs/queries/offset.html)

SODA provides no implicit order and defaults to 1,000 rows on this query interface. Specify both order and limit. First test whether creation time alone identifies a position.

```text
$select=created_date,count(*) as n
$where=W
$group=created_date
$having=count(*) > 1
$order=created_date
$limit=1
```

Two rows shared 2026-12-11 00:02:32. Add the unique key as a tie-breaker, preserving the API's text ordering.

```text
$select=unique_key,created_date
$where=W
$order=created_date,unique_key
$limit=3
```

1. The first three keys were 71431348, 71427644, 71435083.
2. Adding `$offset=3` skipped those rows and returned 71433734, 71429614, 71429108.
3. Remove the offset and replace the filter with the one below. Resume strictly beyond the last pair, including keys still in the same second. This returned the identical second page.

```text
$where=(W) AND (created_date > '2026-12-11T00:00:16.000' OR (created_date = '2026-12-11T00:00:16.000' AND unique_key > '71435083'))
```

**Proposed:** use bounded windows and pair-based continuation for history. Offset positions can shift during inserts or deletions. A cursor also cannot freeze a live table or catch late inserts behind it. Reconcile keys and counts after a window and replay mismatches. The small comparison did not simulate concurrent changes.

## 6. Determine what can change

[System fields and replacement caveat](https://dev.socrata.com/docs/system-fields.html)

```text
$select=count(*) as n,count(resolution_action_updated_date) as actions,count(closed_date) as closed,count(:updated_at) as updates
$where=W
```

Compare timestamp coverage over the same 76,388 requests. Agency action time was populated on 68,131 (8,257 missing), closure time on 54,129 and Socrata update time on all 76,388. Populated closure dates do not imply a Closed status.

A separate unfiltered check measured full-table coverage. All four counts were 23,545,271. Coverage at one point in time cannot demonstrate reliability across updates.

```text
$select=count(*) as n,count(unique_key) as keys,count(created_date) as dates,count(:updated_at) as updates
```

```text
$select=unique_key,created_date,closed_date,status,resolution_action_updated_date,:created_at,:updated_at
$where=(W) AND :updated_at > :created_at
$limit=3
```

Compare platform creation and modification for the same row. Key 71515800 was created in the service system on December 17, closed December 18, created on Socrata at 2026-12-19T02:31:11.301Z and updated at 2026-12-20T02:31:04.695Z. Key 71523555 showed Open alongside a populated closure date. Flag such combinations for review rather than inferring status.

```text
$select=unique_key,created_date,status,:created_at,:updated_at,resolution_action_updated_date
$where=created_date < '2021-01-01T00:00:00' AND :updated_at > '2026-12-01T00:00:00Z'
$limit=2
```

Probe old requests for recent edits. Both returned keys (47399980 and 47807476) had 2020 creation dates, November 2026 agency actions and December 2026 platform updates. This establishes late activity. A single snapshot cannot identify the exact fields changed between versions.

```text
$select=:updated_at,count(*) as n,min(created_date) as oldest
$where=:updated_at >= '2026-12-19T00:00:00Z'
$group=:updated_at
$order=n DESC
$limit=3
```

Find large update batches and their oldest requests. **111,361 rows shared 2026-12-20T02:31:04.695Z**, including a request created January 1, 2020. A timestamp-only checkpoint can skip most of a batch.

**Interpretation.** The hidden fields are fixed UTC timestamps returned when selected explicitly. They describe Socrata records. Agency action time is nullable and specific to agency activity. A publisher replacement may reset platform timestamps at scale. Neither field is proven to provide complete change capture, deletion notices or every intermediate version.

### 6.1 What can we infer after closure?

The [NYC metadata](https://data.cityofnewyork.us/api/views/erm2-nwe9.json) describes agency closure and last agency action separately. The [NYC311 lifecycle](https://portal.311.nyc.gov/about-nyc-311/) describes how agencies handle requests. Neither provides a field-level audit trail. The colon-prefixed Socrata timestamps are hidden system fields, absent from the 44 published business columns. Request them explicitly with `$select`.

**Recheck a known key.** Repeat the projection on five previously seen keys to compare common fields with earlier results.

```text
$select=unique_key,status,closed_date,resolution_action_updated_date,:created_at,:updated_at
$where=unique_key in ('71515800','71523555','71516360','47399980','47807476')
```

For 71515800, closure was 2026-12-18 02:15:20 and the agency action timestamp was 02:15:26. Both predate the first Socrata timestamp for this version of the request. The six-second difference cannot explain the next day's platform update. Administrative processing, corrections or republication are hypotheses. No common field changed on recheck. The dataset's rowsUpdatedAt stayed at 2026-12-20 02:33:01 UTC, so both reads belong to the same publication.

**Check whether status and closure agree.** Group the December creation window W by current status and count non-null closure dates separately.

```text
$select=status,count(*) as n,count(closed_date) as dated
$where=W
$group=status
$limit=15
```

| Current status | Rows | With closure date |
| --- | ---: | ---: |
| Closed | 52,448 | 52,448 |
| In Progress | 21,308 | 497 |
| Open | 2,402 | 1,033 |
| Assigned | 181 | 142 |
| Pending | 46 | 8 |
| Unspecified | 3 | 1 |

Of 54,129 dated rows, 1,681 had another status. This does not prove a Closed-to-Open transition. That requires observing the same key in both states over time.

**Measure recorded lag.** Use the December window W and a second window with more elapsed follow-up time, 2026-09-11 inclusive through 2026-09-18 exclusive. Both group requests by creation date. Restrict the denominator to current Closed rows with a closure date. Each threshold is a separate count using SoQL duration arithmetic.

```text
$select=count(*) as n
$where=(W) AND status='Closed' AND closed_date IS NOT NULL
```

Append `AND resolution_action_updated_date > closed_date` for positive lag. Add `+ 'PT1M'`, `+ 'PT1H'`, `+ 'P1D'`, `+ 'P7D'` or `+ 'P30D'` to the right side to test stricter thresholds. These are nested counts in source wall time. They measure the latest recorded action relative to closure, not the number of edits.

| Test | Dec 11–17 | Sep 11–17 |
| --- | ---: | ---: |
| Closed and dated | 52,448 | 73,271 |
| Action later than closure | 46,927 | 51,121 |
| More than one minute later | 2,333 | 4,866 |
| More than one hour later | 2,284 | 4,811 |
| More than one day later | 731 | 2,440 |
| More than seven days later | 1 | 671 |
| More than 30 days later | Insufficient follow-up | 81 |

- Replacing `>` with `=` and `<` yielded 2,693 equal and 2,828 earlier action times in December. The three groups sum to 52,448. Of 46,927 positive gaps, 44,594 were at most one minute. Do not interpret every positive gap as a later correction.
- Using `date_trunc_ymd(resolution_action_updated_date) > date_trunc_ymd(closed_date)` counted 2,314 later calendar dates. Crossing midnight can take seconds. For the one-day threshold use the duration query.
- Add `AND closed_date < created_date` to the denominator query to detect inverted dates. There were 28 in December. Requiring `closed_date >= created_date` reduced the December over-one-day count to 725 and left the September over-30-day count at 81. Projecting key, agency, status and the three dates for the one December over-seven-day result identified DEP request 71437889, closed December 11 at 14:30 with action December 19 at 00:09.
- Append `AND :updated_at > :created_at` to the December denominator query. All 52,448 matched. This compares platform times only. For September, appending `AND closed_date < '2026-10-01T00:00:00' AND :updated_at >= '2026-12-01T00:00:00Z'` found 39 platform updates well after recorded closure. A platform update alone does not identify a business change.
- The cohorts have different time at risk and agency mixes may differ. These are snapshot counts, not lifetime probabilities. A 30-day closure cutoff would miss some later agency activity.

### 6.2 Can a page end inside an update batch?

Start inside the large group from section 6. Order the system timestamp and text key together.

```text
$select=unique_key,:updated_at
$where=:updated_at >= '2026-12-20T02:31:04.695Z'
$order=:updated_at,unique_key
$limit=3
```

Page one ended at 45325392 after 45286733 and 45307771. As a control, adding `$offset=3` returned 45340061, 45350497, 45358539. Remove the offset and resume with this replacement filter.

```text
$where=:updated_at > '2026-12-20T02:31:04.695Z' OR (:updated_at = '2026-12-20T02:31:04.695Z' AND unique_key > '45325392')
```

The same three keys returned in the same order. All six timestamps were identical. A strict timestamp-only continuation after three records would skip 111,358 remaining members of this batch. The test covers one page boundary within a single publication.


## 7. Access and failure handling

[Application tokens](https://dev.socrata.com/docs/app-tokens.html) · [Response codes](https://dev.socrata.com/docs/response-codes.html)

- **Observed:** public JSON and metadata GETs succeeded without credentials. No throttling test was attempted.
- **Documented:** anonymous traffic shares IP-based limits. For scheduled reads use an application token in the `X-App-Token` header. It identifies the application and is distinct from user authentication. No fixed quota is assumed. Use HTTPS and inject a token from an environment variable such as `SOCRATA_APP_TOKEN`. Keep it out of URLs, logs and Git.
- **Proposed retry policy:** bound concurrency and timeouts. On 429 honor Retry-After if present. For timeouts, transient network errors and 500/502/503/504 retry the same GET with exponential backoff and jitter, at most four attempts total. Defer if the requested wait exceeds the run budget. Split expensive windows after repeated timeouts. Diagnose 400/401/403/404 before retrying. Preserve the last durable checkpoint on failure.

## 8. Proposed source contract v0.1 — pending review

| Area | Acceptance rule |
| --- | --- |
| Grain and identity | One current record per `(dataset_id, unique_key)`. Require nonblank text and reject conflicting duplicates. Keep leading zeros in text identifiers and ZIP codes. |
| Times | Require parseable `created_date`. Preserve offset-free service timestamps as received. Treat America/New_York as a hypothesis pending confirmation, including DST ambiguity. Require parseable UTC `:updated_at` for incremental processing. Keep `:created_at` for diagnostics. |
| Initial projection | Key and timestamps above plus agency, complaint_type, descriptor, borough, status, closed_date and resolution_action_updated_date. Allow missing optional values. Preserve unknown categories and alert on drift. Exclude street addresses, precise coordinates and narratives by default. |
| Schema and quality | Compare API names and types with the metadata before extraction. Log additions. Stop on missing required fields or incompatible type changes. Quarantine malformed records, count them and block checkpoint advancement for unresolved gaps. |
| Closure | Keep closed requests eligible for upsert. Preserve status separately from closure time. Flag inverted dates and status/date mismatches. Exclude inverted intervals from duration metrics. |
| Change handling | For history page by (created_date, unique_key). For updates use a fixed UTC upper bound per run, order by (:updated_at, unique_key), and resume with the same two-part predicate as section 5. Replay an overlap, upsert by key, prevent older versions replacing newer ones and checkpoint only after durable success. |
| Audit and reconciliation | Capture retrieval time in UTC, dataset ID, window, cursor, counts and payload hash. Recheck older windows for late arrivals or disappearances. Investigate missing keys before deleting. Watch for refresh-wide timestamp resets. |
| Cadence | Begin with daily checks after publication. Confirm freshness from metadata and actual data. Treat incomplete or zero days as warnings pending investigation. |

### Before approving ingestion

Repeat the same key sample across daily publications and compare field hashes with update times. Repeat the cursor test across a publication boundary. Confirm timezone and deletion behavior with the publisher. Use observed lag to set overlap and reconciliation intervals. No SLA, page size for production or deletion policy has been validated.
