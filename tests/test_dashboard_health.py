"""Offline health checks with synthetic GraphQL responses."""

import httpx
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from tests.test_dashboard import APP

PAGE = "views/pipeline_health.py"


@pytest.fixture
def service(tmp_path, monkeypatch):
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    monkeypatch.setenv("URBANPULSE_DASHBOARD_MODE", "local")
    st.cache_data.clear()
    data = {"recent": {"results": []}}
    calls = []

    def post(client, url, *, json):
        assert "mutation" not in json["query"]
        calls.append(url)
        if "offline" in data:
            raise httpx.ConnectError("private server error")
        return httpx.Response(200, request=httpx.Request("POST", url), json={"data": data})

    monkeypatch.setattr(httpx.Client, "post", post)
    yield data, calls
    st.cache_data.clear()


def open_health():
    app = AppTest.from_file(str(APP), default_timeout=25).run()
    app.switch_page(PAGE).run()
    assert not app.exception
    return app


def test_history_and_publication(service):
    data, calls = service
    data["recent"]["results"] = [
        dict(jobName="nyc311_incremental_job", creationTime=110, status=status,
             startTime=111, endTime=end)
        for status, end in [("FAILURE", 113.5), ("SUCCESS", 112), ("STARTED", None),
                            ("CANCELED", None), ("QUEUED", None)]
    ]
    data["recent"]["results"].append(dict(jobName="other", status="SUCCESS"))
    data["ingestion"] = {"results": [{"endTime": 3600}]}
    data["bronze"] = {"assetMaterializations": [
        {"timestamp": str(ms), "metadataEntries": [{"label": "status", "text": action}]}
        for ms, action in [(9900000, "skipped"), (8800000, "empty"), (7200000, "recovered")]
    ]}
    app = open_health()
    assert [m.value for m in app.metric] == ["1", "1", "1", "50.0%"]
    assert app.error and len(app.get("plotly_chart")) == 1
    assert list(app.dataframe[0].value["Duration (s)"]) == ["2.50", "1.00", "—", "—", "—"]
    text = " ".join(m.value for m in app.markdown)
    assert "01:00 UTC" in text and "02:00 UTC" in text and "Stale" in text
    app.run()
    assert len(calls) == 1
    app.button[0].click().run()
    assert len(calls) == 2


def test_empty_unavailable_and_snapshot(service, monkeypatch):
    data, calls = service
    app = open_health()
    assert [m.value for m in app.metric] == ["0", "0", "0", "—"]
    data["offline"] = True
    app.button[0].click().run()
    assert not app.exception and all(m.value == "—" for m in app.metric)
    assert app.warning and "private" not in app.warning[0].value
    monkeypatch.setenv("URBANPULSE_DASHBOARD_MODE", "snapshot")
    calls.clear()
    app.run()
    assert not calls and not app.metric and not app.exception
