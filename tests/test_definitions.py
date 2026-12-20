"""Exercise the same definitions entry point used by the Dagster code location."""

import socket
from typing import NoReturn

import dagster as dg
import pytest


def test_profile_loads_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbid_network(*args: object, **kwargs: object) -> NoReturn:
        pytest.fail("Definition loading attempted network access")

    monkeypatch.delenv("SOCRATA_APP_TOKEN", raising=False)
    monkeypatch.setattr(socket, "getaddrinfo", forbid_network)
    monkeypatch.setattr(socket.socket, "connect", forbid_network)

    from urbanpulse_311.definitions import defs
    from urbanpulse_311.resources.socrata import SocrataResource

    project = defs()
    dg.Definitions.validate_loadable(project)

    key = dg.AssetKey("nyc311_source_profile")
    assert {spec.key for spec in project.resolve_all_asset_specs()} == {key}
    profile = project.resolve_assets_def(key)
    assert profile.is_executable
    assert profile.group_names_by_key[key] == "source_monitoring"
    assert "socrata" in profile.required_resource_keys
    assert set(project.resources) == {"socrata"}
    assert isinstance(project.resources["socrata"], SocrataResource)
    assert project.resources["socrata"]._client is None
