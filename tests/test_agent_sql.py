"""Exercise the manual tool against disposable Gold data."""

import duckdb
import pytest

pytest.importorskip("strands")
from urbanpulse_311.agent.tools.sql import execute_gold_sql


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    (tmp_path / "silver").mkdir()
    with duckdb.connect(str(tmp_path / "silver" / "nyc311.duckdb")) as db:
        db.execute("CREATE SCHEMA gold")
        db.execute("""CREATE TABLE gold.mart_daily_requests AS
            SELECT DATE '2026-12-01' + i::INT AS request_date, i AS total_requests
            FROM range(110) t(i)""")
        db.execute("""CREATE TABLE gold.fct_311_requests AS
            SELECT * FROM (VALUES ('A'), ('A'), ('B')) t(borough)""")


def test_dates(catalog):
    result = execute_gold_sql("""SELECT SUM(total_requests) AS requests, COUNT(*) AS days,
        MIN(request_date), MAX(request_date), AVG(total_requests)
        FROM gold.mart_daily_requests
        WHERE request_date >= DATE '2026-12-01' AND request_date < DATE '2027-01-01'""")
    assert result["rows"] == [[465, 31, "2026-12-01", "2026-12-31", 15.0]]


def test_group_and_limit(catalog):
    result = execute_gold_sql("""SELECT borough, COUNT(*) AS n FROM gold.fct_311_requests
        GROUP BY borough ORDER BY n DESC LIMIT 1""")
    assert result["rows"] == [["A", 2]]
    assert not result["truncated"]
    result = execute_gold_sql("SELECT request_date FROM gold.mart_daily_requests")
    assert not result["truncated"] and len(result["rows"]) == 110


def test_bounded_result(catalog, tmp_path):
    with duckdb.connect(str(tmp_path / "silver/nyc311.duckdb")) as db:
        db.execute("""CREATE OR REPLACE TABLE gold.mart_daily_requests AS
            SELECT i AS total_requests FROM range(1200) t(i)""")
    sql = "SELECT total_requests FROM gold.mart_daily_requests ORDER BY total_requests DESC"
    for suffix in ("", " LIMIT 2000"):
        result = execute_gold_sql(sql + suffix)
        assert result["truncated"] and len(result["rows"]) == 1000
        assert result["rows"][0] == [1199] and result["rows"][-1] == [200]
    exact = execute_gold_sql(sql + " LIMIT 1000")
    assert len(exact["rows"]) == 1000 and not exact["truncated"]
    assert execute_gold_sql("SELECT COUNT(*) FROM gold.mart_daily_requests")["rows"] == [[1200]]


def test_all_agency_names(catalog, tmp_path):
    with duckdb.connect(str(tmp_path / "silver" / "nyc311.duckdb")) as db:
        db.execute("""CREATE OR REPLACE TABLE gold.fct_311_requests AS
            SELECT 'Taxi' AS agency_name FROM range(150)
            UNION ALL SELECT 'Agency ' || i FROM range(120) t(i)
            UNION ALL SELECT NULL UNION ALL SELECT '' """)
    sql = """SELECT DISTINCT agency_name FROM gold.fct_311_requests
             WHERE agency_name IS NOT NULL AND agency_name <> '' ORDER BY agency_name"""
    result = execute_gold_sql(sql)
    assert result["rows"] == [[name] for name in sorted(["Taxi"] + [f"Agency {i}" for i in range(120)])]
    assert len(execute_gold_sql(sql + " LIMIT 115")["rows"]) == 115


def test_bound_value(catalog):
    result = execute_gold_sql("SELECT borough FROM gold.fct_311_requests WHERE borough = 'A'' OR 1=1 --'")
    assert result["rows"] == []


@pytest.mark.parametrize("sql", [
    "", "DROP TABLE gold.fct_311_requests", "DELETE FROM gold.fct_311_requests",
    "SELECT COUNT(*) FROM gold.fct_311_requests; SELECT 1",
    "SELECT COUNT(*) FROM main.silver_311_current",
    "SELECT COUNT(*) FROM information_schema.tables",
    "SELECT COUNT(*) FROM other.gold.fct_311_requests",
    "SELECT COUNT(*) FROM gold.unknown", "SELECT secret FROM gold.fct_311_requests",
    "SELECT DISTINCT ON (borough) borough FROM gold.fct_311_requests",
    "SELECT DISTINCT secret FROM gold.fct_311_requests",
    "SELECT DISTINCT borough FROM gold.fct_311_requests WHERE secret IS NOT NULL",
    "SELECT * FROM gold.fct_311_requests", "SELECT COUNT(*) FROM read_csv('x.csv')",
    "SELECT read_blob('x') FROM gold.fct_311_requests",
    "SELECT (SELECT 1) FROM gold.fct_311_requests",
    "SELECT COUNT(*) FROM gold.fct_311_requests CROSS JOIN main.secret",
    "SELECT COUNT(*) FROM gold.fct_311_requests UNION SELECT 1",
    "SELECT borough FROM gold.fct_311_requests WHERE borough IN (SELECT secret FROM main.x)",
])
def test_reject_before_open(sql, monkeypatch):
    monkeypatch.setattr(duckdb, "connect", lambda *a, **kw: pytest.fail("opened database"))
    assert "Unsupported" in execute_gold_sql(sql)["error"]
