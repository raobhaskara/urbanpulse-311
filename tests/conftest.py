import json
import time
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
def published(metadata_payload: dict) -> dict:
    baseline = Path(__file__).parents[1] / "src/urbanpulse_311/contracts/nyc311_schema.json"
    fields = json.loads(baseline.read_text())["fields"]
    metadata_payload["columns"] = [
        {"fieldName": name, "dataTypeName": kind, "id": 101 if name == "unique_key" else i}
        for i, (name, kind) in enumerate(fields.items(), 102)
    ]
    metadata_payload["rowsUpdatedAt"] = int(time.time())
    return metadata_payload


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
