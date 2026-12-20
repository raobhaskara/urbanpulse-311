import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import httpx
import pytest

from urbanpulse_311.resources import socrata

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def metadata_payload() -> dict[str, Any]:
    return json.loads((FIXTURES / "socrata_metadata.json").read_text(encoding="utf-8"))


@pytest.fixture
def sample_payload() -> list[dict[str, Any]]:
    return json.loads((FIXTURES / "socrata_sample.json").read_text(encoding="utf-8"))


@pytest.fixture
def api(monkeypatch: pytest.MonkeyPatch) -> Iterator[Mock]:
    monkeypatch.delenv("SOCRATA_APP_TOKEN", raising=False)
    handler = Mock()
    client = httpx.Client
    clients = []

    def factory(**kwargs: Any) -> httpx.Client:
        instance = client(transport=httpx.MockTransport(handler), **kwargs)
        clients.append(instance)
        return instance

    monkeypatch.setattr(socrata.httpx, "Client", factory)
    monkeypatch.setattr(socrata, "sleep", handler.wait)
    monkeypatch.setattr(socrata.random, "uniform", lambda *_: 0.5)
    yield handler
    assert all(instance.is_closed for instance in clients)
