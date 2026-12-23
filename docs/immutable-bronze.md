# Daily Bronze storage

Select a completed date in Dagster and materialize nyc311_bronze_requests.
Each successful fresh run writes a new observation. Silver reads the current
observation for each day and every committed incremental observation.
Use the [launch guide](partitions-backfills.md#silver-catch-up) for Silver.

Under the configured data root, the daily files use this layout.

```text
bronze/erm2-nwe9/
  current/<YYYY-MM-DD>.json
  daily/<YYYY-MM-DD>/<observation-id>/
    manifest.json
    part-00000.parquet
  operations/<operation-id>/
    intent.json
    seal.json
```

## Implemented contract (4.2.1)

[manifest.py](../src/urbanpulse_311/contracts/manifest.py) operates on dictionaries
and in-memory bytes. The [tests](../tests/test_manifest.py) show synthetic live
and import records. Daily manifest version 1 supports exactly one part,
part-00000.parquet. Its top level carries manifest version, mode, ordered
schema and projection fingerprints, operation and observation UUIDs,
published_at_utc, observation, provenance and parts.

- Build both footers with part_metadata before serialization. Keep
  urbanpulse.observation v1 and include urbanpulse.part with observation ID,
  ordinal and schema identity. Capture time is the original ingested_at_utc.
- After serialization record file length, file SHA-256, ordinal, part name
  and rows. Live page_count counts nonempty data pages. Import provenance
  identifies a data or recovery root, relative path, original digest,
  marker source and reason for unavailable historical details.
- encode_manifest validates and emits deterministic JSON bytes.
  decode_manifest rejects duplicate keys and validates the exact shape.
  verify_part checks the supplied bytes, required footers, Arrow schema,
  counts, v1 payload digest, all row lineage, key uniqueness and daily order.
- The caller must supply trusted publication evidence. Contract checks do
  not authorize an empty day, verify an external event, resolve symlinks,
  or bind a manifest to a filesystem location. Those checks belong at
  extraction and storage boundaries. Multiparts require a
  future version.

## Standalone local storage (4.2.2)

[ObservationStore](../src/urbanpulse_311/storage/observations.py) requires
an explicit absolute data root. The IO manager resolves the root at execution.
The [offline tests](../tests/test_observation_store.py) use temporary roots
and synthetic rows. The caller supplies a stable operation UUID before
extraction. Keep that ID for recovery, including when Dagster retries in
a different run. A fresh operation intentionally creates a distinct snapshot.

1. Enter reserve(day, operation_id) to hold exclusive day and operation
   locks. The intent binds the day, generated observation UUID, promotion
   policy and expected current generation. Use promote=False for imports
   and historical replays. The caller must supply verified import evidence.
2. Call recover() before any fetch. With no sealed attempt, it returns
   None. Unsealed attempts remain isolated for manual inspection. Only
   start a fresh read with the appropriate authorization.
3. Supply publish() with the table, lineage, marker, provenance and both
   counts. Live counts must come from the bounded pre/post reads. Pass
   exact-day approval for an empty result. The storage layer checks this
   evidence without contacting NYC. It does not grant approval itself.
4. Each attempt gets a fresh staging directory. Write and flush Snappy
   Parquet and the manifest, then reopen and compare against the input.
   An immutable operation seal binds the verified manifest digest to the
   attempt. Keep the operations directory with the daily files in backups.
5. After a seal exists, recover() can finish the directory rename or the
   pointer change without fetching again. A missing or damaged sealed
   attempt must stop recovery. A conflicting retry, generation change or
   damaged current pointer must never silently rewind current state.
6. read(day) resolves the current pointer. read(day, observation_id) pins
   a historical copy. Both verify the seal, manifest and part. Only the
   current pointer is replaceable. These reads load one full part into
   memory. Streaming remains future work. An explicit recovery run can re-emit metadata.

**Operational limits.** The lock files use exclusive creation. An actual
process crash may leave either lock. Check its operation ID and PID against
the host and Dagster run history before any manual cleanup. The injected
failure tests exercise exception handling and reopening the store. They
do not simulate a hard power cut. File flushes and same-volume renames
do not establish directory durability across power loss. This protocol
assumes cooperating local writers and a trusted root. Checksums detect
accidental corruption and do not protect against someone rewriting every
copy of the evidence.

### Recovering publication

For an interrupted immutable run, select Bronze alone, the same partition
and data root. Add the following
operations section using the original operation UUID from the first run.

```yaml
ops:
  nyc311_bronze_requests:
    config:
      recovery_operation_id: "<original operation UUID>"
```

The asset checks for a verified publication before extraction. A sealed
attempt can finish a pending rename or pointer update, or report an
already-current observation. Unknown IDs, unsealed attempts, stale
generations and mismatched days fail without new Bronze HTTP calls.
An unsealed attempt needs a separately authorized fresh extraction.
Omitting recovery_operation_id in a new run requests a fresh observation.
A separately selected profile asset still performs its own source checks.

The materialization shows operation ID, observation ID, paths and checksums,
row count, publication marker, recovered and is_current. dagster_run_id
preserves original source lineage. materialization_run_id identifies the
current attempt. On recovery the page count, HTTP attempts and extraction
duration are zero for this attempt. The manifest retains original page
evidence. A recovery run emits a new event without rewriting run history.
