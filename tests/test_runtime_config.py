"""Exercise both HTTP clients and render the actual profile without opening a database."""

from contextvars import Context
from pathlib import Path

import httpx
import pytest
from dbt.config.profile import read_profile
from dbt.config.renderer import ProfileRenderer
from dbt_common.context import set_invocation_context

from dashboard import dagster_api
from urbanpulse_311 import backfill


@pytest.mark.parametrize("setting", [None, " ", "http://dagster:3000/graphql"])
def test_graphql_clients(monkeypatch, setting):
    monkeypatch.delenv("URBANPULSE_DAGSTER_GRAPHQL_URL", raising=False)
    if setting is not None:
        monkeypatch.setenv("URBANPULSE_DAGSTER_GRAPHQL_URL", setting)
    calls = []

    def post(client, url, *, json):
        calls.append(url)
        return httpx.Response(200, request=httpx.Request("POST", url), json={"data": {"ok": True}})

    monkeypatch.setattr(httpx.Client, "post", post)
    dagster_api.query("query { __typename }")
    with httpx.Client(trust_env=False) as client:
        backfill._query(client, "query { __typename }", {})
    expected = "http://dagster:3000/graphql" if setting and setting.strip() else "http://127.0.0.1:3000/graphql"
    assert calls == [expected, expected]


@pytest.mark.parametrize("root,profile,home,expected", [
    ("/runtime/data", None, None, "/runtime/data"),
    ("D:/data", "C:/Users/test", "/home/test", "D:/data"),
    ("", "C:/Users/test", None, "C:/Users/test/urbanpulse_runtime/data"),
    (None, None, "/home/test", "/home/test/urbanpulse_runtime/data"),
])
def test_dbt_duckdb_path(monkeypatch, root, profile, home, expected):
    # On Windows dbt also checks the process for keys missing from its context.
    for key in ("URBANPULSE_DATA_ROOT", "USERPROFILE", "HOME"):
        monkeypatch.delenv(key, raising=False)

    def render():
        env = {"URBANPULSE_DATA_ROOT": root, "USERPROFILE": profile, "HOME": home}
        set_invocation_context({key: value for key, value in env.items() if value is not None})
        config = read_profile(str(Path(__file__).resolve().parents[1] / "analytics"))
        return ProfileRenderer().render_data(config["analytics"]["outputs"]["dev"])

    output = Context().run(render)
    assert output["path"] == f"{expected}/silver/nyc311.duckdb"
