"""Five read-only checks on existing NYC 311 data."""

from textwrap import dedent

import dagster as dg
import duckdb
import pyarrow.parquet as pq

from .assets.bronze_incremental import nyc311_bronze_incremental
from .assets.silver_requests import nyc311_silver_requests_current
from .contracts.nyc311 import DATASET_ID, ContractError
from .sensors import RECEIPTS_SQL, pending_observations
from .storage.checkpoints import committed_updates
from .storage.incremental import PART, _digest
from .storage.observations import _id, _ordinary, _record


@dg.asset_check(asset=nyc311_bronze_incremental, required_resource_keys={"bronze_parquet"})
def bronze_row_count_matches_manifest(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
    """Compare the latest committed observation with its Parquet footer."""
    store = context.resources.bronze_parquet.observation_store()
    commits = committed_updates(store)
    if not commits:
        return dg.AssetCheckResult(
            passed=False, description="No committed incremental observation.",
            metadata={
                "sql_scope": "SQLite control/nyc311.sqlite, if initialized",
                "validation_sql": "SELECT count(*) FROM incremental_commits",
                "investigation_sql": "SELECT generation, observation_id FROM incremental_commits "
                                     "ORDER BY generation DESC LIMIT 10",
            },
        )
    latest = commits[-1]
    oid = _id(latest.observation_id)
    manifest = store._path("incremental", oid, "manifest.json")
    part = store._path("incremental", oid, PART)
    base = f"<DATA_ROOT>/bronze/{DATASET_ID}/incremental/{oid}"
    queries = {
        "sql_scope": "DuckDB diagnostic for the Python row-count check. Replace <DATA_ROOT>.",
        "validation_sql": (
            'SELECT m."rows" AS expected_rows, p.num_rows AS actual_rows\n'
            f"FROM read_json_auto('{base}/manifest.json') m\n"
            f"CROSS JOIN parquet_file_metadata('{base}/{PART}') p"
        ),
        "investigation_sql": (
            "SELECT DISTINCT row_group_id, row_group_num_rows\n"
            f"FROM parquet_metadata('{base}/{PART}') ORDER BY row_group_id"
        ),
    }
    if not manifest.is_file() or not part.is_file():
        return dg.AssetCheckResult(passed=False, metadata=queries, description="Missing incremental manifest or part.")
    doc = _record(manifest)
    expected = doc["rows"]
    actual = pq.read_metadata(part).num_rows
    trusted = _digest(manifest) == latest.manifest_sha256 and doc["observation_id"] == oid
    return dg.AssetCheckResult(
        passed=trusted and actual == expected,
        metadata={**queries, "observation_id": oid, "expected_rows": expected, "actual_rows": actual,
                  "manifest_matches_checkpoint": trusted},
    )


def _silver_check(
    context: dg.AssetCheckExecutionContext, metric: str, violations: str,
    severity: dg.AssetCheckSeverity = dg.AssetCheckSeverity.ERROR,
) -> dg.AssetCheckResult:
    """Count the same rows that the operator can inspect in DuckDB."""
    detail = dedent(violations).strip()
    sql = f"SELECT count(*) FROM (\n{detail}\n) AS violations"
    store = context.resources.bronze_parquet.observation_store()
    folder = _ordinary(store.root.parent.parent / "silver")
    database = _ordinary(folder / "nyc311.duckdb")
    _ordinary(database.with_suffix(".duckdb.wal"))
    with duckdb.connect(str(database), read_only=True) as db:
        count = db.execute(sql).fetchone()[0]
    return dg.AssetCheckResult(
        passed=count == 0, severity=severity,
        metadata={metric: count, "validation_sql": sql, "investigation_sql": detail},
    )


@dg.asset_check(asset=nyc311_silver_requests_current, required_resource_keys={"bronze_parquet"})
def silver_unique_keys(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
    return _silver_check(context, "duplicate_keys", """
        SELECT unique_key, count(*) AS occurrences
        FROM silver_311_current
        GROUP BY unique_key HAVING count(*) > 1
    """)


@dg.asset_check(asset=nyc311_silver_requests_current, required_resource_keys={"bronze_parquet"})
def silver_required_fields(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
    return _silver_check(context, "rows_with_nulls", """
        SELECT unique_key, created_date, source_updated_at
        FROM silver_311_current
        WHERE unique_key IS NULL OR created_date IS NULL OR source_updated_at IS NULL
    """)


@dg.asset_check(asset=nyc311_silver_requests_current, required_resource_keys={"bronze_parquet"})
def silver_valid_closure_dates(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
    return _silver_check(context, "early_closures", """
        SELECT unique_key, created_date, closed_date, status, agency, complaint_type,
               date_diff('minute', closed_date::TIMESTAMP, created_date::TIMESTAMP)
                   AS minutes_closed_before_creation
        FROM silver_311_current
        WHERE closed_date IS NOT NULL AND closed_date::TIMESTAMP < created_date::TIMESTAMP
    """, severity=dg.AssetCheckSeverity.WARN)


@dg.asset_check(asset=nyc311_silver_requests_current, required_resource_keys={"bronze_parquet"})
def silver_observation_receipts(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
    store = context.resources.bronze_parquet.observation_store()
    queries = {
        "sql_scope": "DuckDB receipt input. Python compares eligible Bronze IDs, types and digests.",
        "validation_sql": RECEIPTS_SQL,
        "investigation_sql": (
            "SELECT observation_id, observation_type, manifest_sha256, processed_at\n"
            "FROM silver_processed_observations ORDER BY processed_at DESC LIMIT 50"
        ),
    }
    try:
        pending = pending_observations(store, pause_on_conflict=False)
    except ContractError as exc:
        return dg.AssetCheckResult(passed=False, description=str(exc), metadata=queries)
    assert isinstance(pending, dict)
    if pending:
        # The sensor validates UUIDs, types and hex digests. Bound the UI sample.
        sample = ",\n".join(
            f"('{oid}', '{kind}', '{digest}')"
            for oid, (kind, digest) in list(pending.items())[:50]
        )
        queries["investigation_sql"] = (
            f"WITH expected(observation_id, observation_type, manifest_sha256) AS (VALUES\n{sample}\n)\n"
            "SELECT * FROM expected ANTI JOIN silver_processed_observations\n"
            "USING (observation_id, observation_type, manifest_sha256)"
        )
    return dg.AssetCheckResult(
        passed=not pending, metadata={**queries, "missing_receipts": len(pending)}
    )


NYC311_CHECKS = [
    bronze_row_count_matches_manifest, silver_unique_keys, silver_required_fields,
    silver_valid_closure_dates, silver_observation_receipts,
]
