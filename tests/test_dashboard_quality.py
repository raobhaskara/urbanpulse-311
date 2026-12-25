"""Offline Data Quality navigation and result handling."""

import httpx
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from tests.test_dashboard import APP

PAGE = "views/data_quality.py"


def check(name, passed, severity="ERROR"):
    return {"name": name, "executionForLatestMaterialization": {"evaluation": {
        "timestamp": 3600, "severity": severity, "success": passed, "metadataEntries": [],
    }}}


@pytest.fixture
def quality(tmp_path, monkeypatch):
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("URBANPULSE_DASHBOARD_MODE", "local")
    st.cache_data.clear()
    nodes = []
    for asset in ("nyc311_bronze_incremental", "nyc311_silver_requests_current",
                  "stg_311_requests", "fct_311_requests", "mart_daily_requests",
                  "mart_agency_performance", "mart_borough_summary"):
        nodes.append({"assetKey": {"path": [asset]}, "assetChecksOrError": {"checks": []}})
    warning = check("early", False, "WARN")
    warning["executionForLatestMaterialization"]["evaluation"]["metadataEntries"] = [
        {"label": "validation_sql", "text": "SELECT count(*) FROM example"},
        {"label": "investigation_sql", "text": "SELECT * FROM example"},
        {"label": "early_closures", "intValue": 7},
        {"label": "private", "text": "secret details"},
    ]
    nodes[0]["assetChecksOrError"]["checks"] = [check("rows", False)]
    nodes[1]["assetChecksOrError"]["checks"] = [
        warning, check("keys", True, "WARN"),
        {"name": "missing", "executionForLatestMaterialization": None},
        {"name": "busy", "executionForLatestMaterialization": {"evaluation": None}},
    ]
    nodes[2]["assetChecksOrError"]["checks"] = [check("unique", True)]
    calls = []

    def post(client, url, *, json):
        assert "mutation" not in json["query"]
        calls.append(url)
        return httpx.Response(200, request=httpx.Request("POST", url),
                              json={"data": {"assetNodes": nodes}})

    monkeypatch.setattr(httpx.Client, "post", post)
    yield nodes, calls
    st.cache_data.clear()


def open_quality():
    app = AppTest.from_file(str(APP), default_timeout=25).run()
    app.switch_page(PAGE).run()
    assert not app.exception
    return app


def test_classification_filters_and_sql(quality):
    _, calls = quality
    app = open_quality()
    assert [m.value for m in app.metric] == ["6", "2", "1", "1", "1", "1"]
    app.selectbox[1].select("Warning").run()
    assert len(app.dataframe[0].value) == 1
    assert app.dataframe[0].value["Failure severity"].iloc[0] == "WARN"
    assert len(app.code) == 2 and "SELECT count" in app.code[0].value
    assert "secret details" not in str(app)
    app.selectbox[0].select("dbt").run()
    assert app.info and not app.dataframe and not app.code
    app.selectbox[1].select("All").run()
    assert list(app.dataframe[0].value["Check"]) == ["unique"]
    assert not app.code and len(calls) == 1


def test_refresh_incomplete_and_snapshot(quality, monkeypatch):
    nodes, calls = quality
    app = open_quality()
    nodes.clear()
    app.button[0].click().run()
    assert len(calls) == 2 and app.warning and not app.exception
    assert app.metric and all(m.value == "—" for m in app.metric)
    monkeypatch.setenv("URBANPULSE_DASHBOARD_MODE", "snapshot")
    app.run()
    assert len(calls) == 2 and not app.metric and not app.code
