# Phase 3 review | December 20, 2026

Local review of `feature/nyc311-partitions-backfills` based on `75f2d38`.
External review is pending. The [backfill report](partitions-backfills.md#phase-37-native-seven-day-backfill)
contains per-day measurements. Phase 3.8 used local files and event history only.

## Acceptance evidence

| # | Result | Evidence |
|---|---|---|
| 01 | Met | Native daily calendar starts 2020-01-01. |
| 02 | Met | America/New_York, end_offset 0, completed days only. [Calendar tests](../tests/test_partitions.py) cover DST and leap day. |
| 03 | Met | Partition key supplies the date. Legacy source_date config is rejected. |
| 04 | Met | Each query includes local midnight and excludes the next midnight. |
| 05 | Met | [Pagination tests](../tests/test_pagination.py) exercise ordering by created_date and text unique_key. |
| 06 | Met | IO uses output and mapped input partitions, including a previous-day read. |
| 07 | Met | [IO tests](../tests/test_parquet_io_manager.py) reject conflicting partition and row lineage. |
| 08 | Met | Bronze retains profile lineage and can run alone. The profile imposes no same-run gate. |
| 09 | Met | One nyc311_api operation slot on this instance. Seven extraction steps ran without overlap. |
| 10 | Met | December 11 materialized in run 864576f6-9e41-4d56-a600-35dbca4ccefa. |
| 11 | Met | Native backfill lfttltau succeeded for December 11-17, one run per day. |
| 12 | Met | [Synthetic recovery](../tests/test_partition_recovery.py) retried only December 14, 2024 after failure. |
| 13 | Met | All six neighboring file digests remained unchanged in that test. |
| 14 | Met | Empty output requires exact-day approval, two zero counts and a stable publication. It cannot replace nonempty data. |
| 15 | Met | Parquet urbanpulse.observation and Dagster metadata agreed. All seven recomputed payload digests matched. |
| 16 | Met | IO tests exercise locks and failure before atomic replacement with os.replace. |
| 17 | Partial | Timings are available. The sampler missed live backfill worker peaks. See [measurement limits](partitions-backfills.md#phase-38-offline-review). |
| 18 | Met | 148 tests passed. Lock, TOML, YAML, definition checks and discovery succeeded. |
| 19 | Met | Git inventory and dry run showed no runtime datasets or credential files. Pattern screening has limited coverage. |
| 20 | Met | README, partition guide, project status and contributor instructions reflect the milestone. |

## Reconciliation and review questions

The seven files contained 76,388 distinct keys across 80 pages and 2,436,025 bytes.
Extraction took 35.891 seconds summed across runs. The backfill took 154.811 seconds
including orchestration. All files shared publication marker 1797820339. Both
recovery copies matched recorded checksums and their replacements across the
18 source fields. Preserve the 37 records with closure before creation for quality review.

- Is the New York interpretation of offset-free creation times confirmed by the publisher?
- What overlap and replay rules are justified by changes across publications?
  Counts and publication markers alone cannot guarantee a consistent snapshot.
- Should immutable observation history and versioned Bronze files precede incremental work?
  Replacement loses prior versions. Missing observation metadata can resemble a legacy file.
  A crash after replacement can leave Dagster history behind disk state. Reconcile before retry.
- Recheck the beta backfill_policy API on Dagster upgrades. Separate instances do not share the local pool.

## Approved commit order

1. `feat(bronze): add partition and observation contracts` with their focused tests.
2. `feat(dagster): publish daily Bronze partitions with controlled backfills` with runtime controls and remaining tests.
3. `docs(bronze): document partition recovery and Phase 3 validation` with the review and project guidance.
