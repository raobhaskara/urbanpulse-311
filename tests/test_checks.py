"""Check real Dagster evaluations against disposable observations only."""

import dagster as dg
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tests.test_silver import DAY, execute, publish, publish_changes, row
from urbanpulse_311.definitions import defs
from urbanpulse_311.storage.incremental import PART


@pytest.fixture
def quality(tmp_path, monkeypatch):
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    return defs().resolve_job_def("nyc311_quality_job")


def evaluate(job):
    run = job.execute_in_process()
    assert run.success and not run.get_asset_materialization_events()
    checks = {event.check_name: event for event in run.get_asset_check_evaluations()}
    assert len(checks) == 5
    return checks


def verify_sql(checks, tmp_path, *, failing):
    with duckdb.connect(str(tmp_path / "silver/nyc311.duckdb"), read_only=True) as db:
        for name, check in checks.items():
            def query(key):
                sql = check.metadata[key].value.replace("<DATA_ROOT>", tmp_path.as_posix())
                return db.execute(sql).fetchall()

            counts = query("validation_sql")
            details = query("investigation_sql")
            if name == "bronze_row_count_matches_manifest":
                assert counts == [(1, 2 if failing else 1)]
                assert sum(size for _, size in details) == counts[0][1]
            elif name == "silver_observation_receipts":
                assert len(counts) == (1 if failing else 2)
                if failing:
                    assert len(details) == 1 and details[0][1] == "incremental"
            else:
                assert counts == [(len(details),)] and len(details) == int(failing)
                if failing and name == "silver_valid_closure_dates":
                    assert details[0][-1] == 1440


def test_checks_only_and_eligible_history(quality, tmp_path, api, published):
    publish(tmp_path, DAY, "1001")
    publish(tmp_path, DAY, "1001", closed=True)
    publish_changes(tmp_path, api, published, [row("1002")])
    assert execute(tmp_path)["processed_observations"] == 2
    checks = evaluate(quality)
    verify_sql(checks, tmp_path, failing=False)
    assert all(check.passed for check in checks.values())
    assert checks["bronze_row_count_matches_manifest"].metadata["actual_rows"].value == 1
    api.assert_not_called()


def test_nonblocking_failures(quality, tmp_path, api, published):
    publish(tmp_path, DAY, "1001")
    database = execute(tmp_path)["database"]
    # Leave one incremental observation unprocessed and change only its test footer count.
    directory = publish_changes(tmp_path, api, published, [row("1002")])
    pq.write_table(pa.table({"unique_key": ["1002", "1003"]}), directory / PART)
    with duckdb.connect(database) as db:
        # An unconstrained fixture permits duplicates that the real primary key prevents.
        db.execute("DROP TABLE silver_311_current")
        db.execute("""
            CREATE TABLE silver_311_current AS
            SELECT *, 'Closed' AS status, 'TEST' AS agency, 'Test' AS complaint_type
            FROM (VALUES
                ('1', '2024-12-07', '2024-12-06', '2024-12-08'),
                ('1', '2024-12-07', NULL, NULL)
            ) AS t(unique_key, created_date, closed_date, source_updated_at)
        """)
    checks = evaluate(quality)
    verify_sql(checks, tmp_path, failing=True)
    for name, metric in {
        "bronze_row_count_matches_manifest": "actual_rows",
        "silver_unique_keys": "duplicate_keys",
        "silver_required_fields": "rows_with_nulls",
        "silver_valid_closure_dates": "early_closures",
        "silver_observation_receipts": "missing_receipts",
    }.items():
        check = checks[name]
        assert not check.passed
        assert check.metadata[metric].value == (2 if metric == "actual_rows" else 1)
        assert check.severity == (dg.AssetCheckSeverity.WARN if metric == "early_closures"
                                  else dg.AssetCheckSeverity.ERROR)
    api.assert_not_called()


def test_blocking_error_stops_downstream():
    ran = []

    @dg.asset
    def upstream():
        ran.append("upstream")

    @dg.asset_check(asset=upstream, blocking=True)
    def reject():
        return dg.AssetCheckResult(passed=False, severity=dg.AssetCheckSeverity.ERROR)

    @dg.asset(deps=[upstream])
    def downstream():
        ran.append("downstream")

    result = dg.materialize([upstream, reject, downstream], raise_on_error=False)
    assert not result.success and ran == ["upstream"]
    evaluation, = result.get_asset_check_evaluations()
    assert evaluation.check_name == "reject" and not evaluation.passed
