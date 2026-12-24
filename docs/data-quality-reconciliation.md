# Phase 6 — Data quality and reconciliation

Run `nyc311_quality_job` to inspect existing local files. It selects only checks, loads no asset inputs and makes no NYC requests. Dagster records evaluations in its instance. The four Phase 5 jobs keep their original asset selections and do not run these checks.

## Try it in Dagster

1. Start Dagster with `.\scripts\start-dagster.ps1` from the repository root, or reload the code location if Dagster is already running. Use the same data root as ingestion.
2. For a complete demonstration, use an existing committed incremental observation and a populated Silver database. Wait for writers to finish and close any writable DuckDB sessions.
3. Open **Jobs**, choose **nyc311_quality_job**, open **Launchpad** and launch with the default configuration. No partition or source date is needed.
4. Open the run and inspect the asset check evaluations. Under **Assets**, open `nyc311_bronze_incremental` or `nyc311_silver_requests_current` and select **Checks** to inspect individual results, history and metadata.

| Check | Passing condition | Evidence |
| --- | --- | --- |
| `bronze_row_count_matches_manifest` | Latest SQLite-committed incremental manifest matches its recorded identity and digest, and the Parquet footer row count agrees | Observation ID, expected and actual rows, manifest match |
| `silver_unique_keys` | No repeated request keys | Duplicate key groups |
| `silver_required_fields` | No null `unique_key`, `created_date` or `source_updated_at` | Rows missing any required value |
| `silver_valid_closure_dates` | No closure before creation. Open requests may have no closure date | Early closures (WARN) |
| `silver_observation_receipts` | Promoted daily and committed incremental observations match Silver receipts by ID, type and manifest digest | Missing count or mismatch description |

Superseded daily snapshots and uncommitted incremental work do not require receipts. Earlier daily receipts may remain. Reconciliation checks processing coverage. Multiple observations can update one Silver key, so equal Bronze and Silver row totals are unnecessary.

## Copy the SQL

Reload the code location and run `nyc311_quality_job` again. Earlier evaluations retain their original metadata. Open **Assets → nyc311_silver_requests_current → Checks → silver_valid_closure_dates** and select the latest evaluation. Expand the metadata values to copy the query text.

- Run `validation_sql` in the Silver DuckDB database to reproduce a Silver count. Run `investigation_sql` to list the corresponding violations. For closure dates, append `ORDER BY minutes_closed_before_creation DESC` to see the largest discrepancies first.
- For Bronze, read `sql_scope`. Replace `<DATA_ROOT>` with the absolute data directory using forward slashes. DuckDB compares manifest and footer counts and can list row groups. Python also verifies manifest identity and checksum. Without any committed observation the diagnostic targets the SQLite ledger instead.
- For receipts, `validation_sql` shows the Silver input to Python's comparison. If receipts are missing, `investigation_sql` rechecks up to 50 missing identities against DuckDB. Otherwise it shows the latest 50 receipts for review.

Queries read current files and tables. Results can change after another sync. Counts and SQL are stored in Dagster, without individual service-request records.

## Interpret a result

Each `@asset_check` returns an `AssetCheckResult` with a pass flag and supporting metadata. Four checks use the default ERROR severity. The date check uses WARN. All five are non-blocking, so a successful run can contain failed checks. Missing incremental history produces a failed Bronze check. An inaccessible database or unreadable file can cause an execution error.

Run `uv run --locked --offline pytest -q tests/test_checks.py` for temporary examples. The isolated `blocking=True` example demonstrates that a failed ERROR check prevents a downstream asset in the same run from executing. No production check blocks ingestion.

## Deferred

Daily partition footer checks, full historical scans, consistent snapshots during concurrent writes, trend reporting, thresholds, scheduled checks, alerting and remediation are outside this proof of concept. A footer count alone cannot verify file contents or source completeness.
