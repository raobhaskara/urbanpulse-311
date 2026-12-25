"""Exercise the UI against disposable Gold data only."""

import json
from datetime import date

import duckdb
import pytest
from streamlit.testing.v1 import AppTest

from tests.test_dashboard import APP


@pytest.fixture
def database(tmp_path, monkeypatch):
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("URBANPULSE_DASHBOARD_MODE", "local")
    path = tmp_path / "silver" / "nyc311.duckdb"
    path.parent.mkdir()
    with duckdb.connect(str(path)) as db:
        db.execute("""
            CREATE SCHEMA gold;
            CREATE TABLE gold.fct_311_requests AS
            SELECT *, current_timestamp AS source_updated_at FROM (VALUES
                (DATE '2026-01-01','QUEENS','A','Closed',true,2.0),
                (DATE '2026-01-01','QUEENS','A','Closed',true,4.0),
                (DATE '2026-01-01','QUEENS','A','Closed',true,NULL),
                (DATE '2026-01-03','BRONX','B','Closed',true,9.0),
                (DATE '2026-01-03','BRONX','B','Open',false,NULL),
                (DATE '2026-01-03','BRONX','B','In Progress',false,NULL)
            ) AS t(request_date, borough, agency, status, is_closed, resolution_hours)
        """)
    return path


def values(app):
    assert not app.exception
    return [m.value for m in app.metric]


def test_filters_metrics_and_gaps(database):
    app = AppTest.from_file(str(APP), default_timeout=25).run()
    assert values(app) == ["6", "1", "4", "66.67%", "5.0 h"]
    assert len(app.get("plotly_chart")) == 3
    layout = json.loads(app.get("plotly_chart")[0].proto.spec)["layout"]
    assert layout["xaxis"]["automargin"] and layout["yaxis"]["automargin"]
    assert layout["yaxis"]["title"]["text"] == "Requests"
    assert layout["margin"]["l"] >= 60 and layout["margin"]["b"] >= 40
    assert len(app.dataframe[0].value) == 2
    app.multiselect(key="boroughs").select("QUEENS").run()
    assert values(app) == ["3", "0", "3", "100.00%", "3.0 h"]
    app.multiselect(key="agencies").select("B").run()
    assert values(app) == ["—"] * 5
    app.button[1].click().run()
    assert values(app)[0] == "6"
    app.date_input[0].set_value((date(2026, 1, 3), date(2026, 1, 3))).run()
    assert values(app)[0] == "3"


def test_cache_refresh_and_lock(database):
    app = AppTest.from_file(str(APP), default_timeout=25).run()
    assert values(app)[0] == "6"
    with duckdb.connect(str(database)) as db:
        db.execute("DELETE FROM gold.fct_311_requests WHERE status='Closed'")
        app.run()
        assert values(app)[0] == "6"
        app.button[0].click().run()
        assert values(app) == ["—"] * 5
        assert str(database) not in app.warning[0].value
    app.button[0].click().run()
    assert values(app) == ["2", "1", "0", "0.00%", "—"]


def test_stale_and_empty_gold(database):
    with duckdb.connect(str(database)) as db:
        db.execute("UPDATE gold.fct_311_requests SET source_updated_at = '2020-01-01'")
    app = AppTest.from_file(str(APP), default_timeout=25).run()
    assert values(app)[0] == "6"
    assert "48 hours" in app.warning[0].value
    with duckdb.connect(str(database)) as db:
        db.execute("DELETE FROM gold.fct_311_requests")
    app.button[0].click().run()
    assert values(app) == ["0", "0", "0", "—", "—"]


def test_snapshot_does_not_connect(database, monkeypatch):
    monkeypatch.setenv("URBANPULSE_DASHBOARD_MODE", "snapshot")
    monkeypatch.setattr(duckdb, "connect", lambda *a, **kw: pytest.fail("local read"))
    app = AppTest.from_file(str(APP), default_timeout=25).run()
    assert not app.exception and not app.metric and not app.get("plotly_chart")
