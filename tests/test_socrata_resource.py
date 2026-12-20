from collections.abc import Iterator
from email.utils import formatdate
from time import time
from unittest.mock import Mock

import httpx
import pytest

from urbanpulse_311.resources import socrata
from urbanpulse_311.resources.socrata import SocrataError, SocrataResource

DATASET = "erm2-nwe9"
FIELDS = ("unique_key", "created_date", ":updated_at")


@pytest.fixture
def api(monkeypatch: pytest.MonkeyPatch) -> Iterator[Mock]:
    monkeypatch.delenv("SOCRATA_APP_TOKEN", raising=False)
    handler = Mock()
    client = httpx.Client
    clients = []

    def factory(**kwargs) -> httpx.Client:
        instance = client(transport=httpx.MockTransport(handler), **kwargs)
        clients.append(instance)
        return instance

    monkeypatch.setattr(socrata.httpx, "Client", factory)
    monkeypatch.setattr(socrata, "sleep", handler.wait)
    monkeypatch.setattr(socrata.random, "uniform", lambda *_: 0.5)
    yield handler
    assert all(instance.is_closed for instance in clients)


def test_profile_requests(api: Mock, metadata_payload: dict, sample_payload: list[dict]) -> None:
    api.side_effect = [httpx.Response(200, json=value) for value in (metadata_payload, sample_payload)]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        api.assert_not_called()
        assert resource.get_dataset_metadata(DATASET) == metadata_payload
        assert resource.get_sample(DATASET, FIELDS) == sample_payload
    first, second = (call.args[0] for call in api.call_args_list)
    assert str(first.url) == "https://data.cityofnewyork.us/api/views/erm2-nwe9.json"
    assert first.extensions["timeout"]["connect"] == 10
    assert first.extensions["timeout"]["read"] == 30
    assert second.url.path == "/resource/erm2-nwe9.json"
    assert dict(second.url.params) == {"$select": ",".join(FIELDS), "$limit": "1"}
    assert "X-App-Token" not in first.headers


@pytest.mark.parametrize("token", ["", " ", "fake-token"])
def test_token_at_execution(api: Mock, monkeypatch: pytest.MonkeyPatch, token: str) -> None:
    config = SocrataResource()
    monkeypatch.setenv("SOCRATA_APP_TOKEN", token)
    api.return_value = httpx.Response(401, text="fake-token")
    with config.process_config_and_initialize_cm() as resource:
        with pytest.raises(SocrataError, match="401") as error:
            resource.get_dataset_metadata(DATASET)
    request = api.call_args.args[0]
    assert request.headers.get("X-App-Token") == (token.strip() or None)
    assert "fake-token" not in str(request.url) + str(error.value) + repr(config)
    api.assert_called_once()


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_retry_then_success(api: Mock, status: int, metadata_payload: dict) -> None:
    api.side_effect = [
        httpx.Response(status, headers={"Retry-After": "7"}),
        httpx.Response(200, json=metadata_payload),
    ]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        assert resource.get_dataset_metadata(DATASET) == metadata_payload
    api.wait.assert_called_once_with(7)
    assert api.call_count == 2


@pytest.mark.parametrize("failure", [httpx.Response(503), httpx.ReadTimeout("secret")])
def test_exhaustion(api: Mock, failure: httpx.Response | httpx.ReadTimeout) -> None:
    api.side_effect = [failure] * 4
    with pytest.raises(SocrataError, match="4 attempts") as error:
        with SocrataResource().process_config_and_initialize_cm() as resource:
            resource.get_sample(DATASET, FIELDS)
    assert api.call_count == 4
    assert "secret" not in str(error.value)
    assert [call.args[0] for call in api.wait.call_args_list] == [2.5, 4.5, 8.5]


@pytest.mark.parametrize("value", ["61", formatdate(time() + 3600, usegmt=True)])
def test_defer_long_wait(api: Mock, value: str) -> None:
    api.return_value = httpx.Response(429, headers={"Retry-After": value})
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises(SocrataError, match="budget"):
            resource.get_dataset_metadata(DATASET)
    api.assert_called_once()
    api.wait.assert_not_called()


@pytest.mark.parametrize("response", [
    httpx.Response(302, headers={"Location": "https://example.org"}),
    httpx.Response(400), httpx.Response(403), httpx.Response(404),
    httpx.Response(200, text="<html>"), httpx.Response(200, json={}),
])
def test_permanent_failure(api: Mock, response: httpx.Response) -> None:
    api.return_value = response
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises(SocrataError):
            resource.get_dataset_metadata(DATASET)
    api.assert_called_once()
    api.wait.assert_not_called()


@pytest.mark.parametrize("payload", [{}, [1], [{}, {}]])
def test_sample_shape(api: Mock, payload: object) -> None:
    api.return_value = httpx.Response(200, json=payload)
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises(SocrataError):
            resource.get_sample(DATASET, FIELDS)


def test_reject_unbounded_queries(api: Mock) -> None:
    with SocrataResource().process_config_and_initialize_cm() as resource:
        for fields, limit in [((), 1), (("count(*)",), 1), (FIELDS, 0), (FIELDS, 11)]:
            with pytest.raises(ValueError):
                resource.get_sample(DATASET, fields, limit)
        with pytest.raises(ValueError):
            resource.get_dataset_metadata("../other")
    api.assert_not_called()


def test_untrusted_host(api: Mock) -> None:
    with pytest.raises(ValueError, match="trusted"):
        with SocrataResource(base_url="https://example.org").process_config_and_initialize_cm():
            pytest.fail("Unexpected successful initialization")
    api.assert_not_called()
