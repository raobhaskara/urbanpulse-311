"""Streamlit shell tests without a web server, live queries."""

from pathlib import Path

import httpx
import streamlit as st
from streamlit.testing.v1 import AppTest

APP = Path(__file__).resolve().parents[1] / "dashboard" / "app.py"


def test_local_navigation(monkeypatch, tmp_path):
    def offline(*args, **kwargs):
        raise httpx.ConnectError("offline")

    st.cache_data.clear()
    monkeypatch.setattr(httpx.Client, "post", offline)
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path))
    monkeypatch.delenv("URBANPULSE_DASHBOARD_MODE", raising=False)
    app = AppTest.from_file(str(APP), default_timeout=15).run()
    for file, title in (
        ("business", "Business Analytics"),
        ("pipeline_health", "Pipeline Health"),
        ("data_quality", "Data Quality"),
    ):
        if file != "business":
            app.switch_page(f"views/{file}.py").run()
        assert not app.exception
        assert app.title[0].value == title
        assert app.metric and all(metric.value == "—" for metric in app.metric)
        assert "LOCAL · NOT CONNECTED" in " ".join(item.value for item in app.markdown)


def test_nonlocal_override_blocks_live_access(monkeypatch):
    monkeypatch.setenv("URBANPULSE_DASHBOARD_MODE", "snapshot")
    app = AppTest.from_file(str(APP), default_timeout=15).run()
    assert not app.exception
    assert app.error and not app.metric
    monkeypatch.setenv("URBANPULSE_DASHBOARD_MODE", "invalid")
    app.run()
    assert app.error and not app.metric
