"""Exercise direct tool calls against disposable catalogs without inference."""

import duckdb
import pytest


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    pytest.importorskip("strands")
    from urbanpulse_311.agent.tools.metadata import get_gold_metadata

    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    folder = tmp_path / "silver"
    folder.mkdir()
    return folder / "nyc311.duckdb", get_gold_metadata


def test_approved_metadata_only(catalog):
    path, get_metadata = catalog
    with duckdb.connect(str(path)) as db:
        db.execute("CREATE SCHEMA gold")
        db.execute("CREATE TABLE main.fct_311_requests (borough VARCHAR)")
        db.execute("CREATE TABLE gold.private_table (unique_key VARCHAR)")
        db.execute("CREATE TABLE gold.fct_311_requests (request_date DATE, internal_note VARCHAR)")
        db.execute("CREATE VIEW gold.mart_daily_requests AS SELECT 1::BIGINT AS total_requests")
    result = get_metadata()
    assert result["schema"] == "gold"
    assert set(result["tables"]) == {"fct_311_requests", "mart_daily_requests"}
    assert result["tables"]["fct_311_requests"]["columns"] == {"request_date": "DATE"}
    assert set(result["definitions"]) == {"request_date", "total_requests"}
    assert "received" in result["definitions"]["request_date"]
    assert "coverage" in result


def test_missing_database_or_models(catalog):
    path, get_metadata = catalog
    assert "error" in get_metadata()
    assert not path.exists()
    with duckdb.connect(str(path)):
        pass
    assert "No approved" in get_metadata()["error"]


def test_busy_database(catalog, monkeypatch):
    path, get_metadata = catalog
    path.touch()

    def busy(database, *, read_only):
        assert read_only
        raise duckdb.IOException("sensitive path")

    monkeypatch.setattr(duckdb, "connect", busy)
    message = get_metadata()["error"]
    assert "writer" in message and "sensitive" not in message
