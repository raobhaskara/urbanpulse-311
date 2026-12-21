import json
from datetime import UTC, date, datetime
from pathlib import Path
from unittest.mock import Mock

import httpx
import pytest

from urbanpulse_311.contracts.bronze import BUSINESS_FIELDS, SOURCE_FIELDS, Lineage
from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.extraction import nyc311
from urbanpulse_311.resources import socrata
from urbanpulse_311.resources.socrata import SocrataError, SocrataResource

DAY = Lineage(date(2026, 12, 11), date(2026, 12, 12), datetime(2026, 12, 13, tzinfo=UTC), "run")
FIRST, LAST = json.loads((Path(__file__).parent / "fixtures/bronze_pages.json").read_text())
WHERE = "created_date >= '2026-12-11T00:00:00' AND created_date < '2026-12-12T00:00:00'"


@pytest.fixture
def metadata(metadata_payload: dict) -> dict:
    columns = metadata_payload["columns"]
    names = {c["fieldName"] for c in columns}
    columns.extend(
        {"fieldName": k, "dataTypeName": "calendar_date" if k == "due_date" else "text"}
        for k in BUSINESS_FIELDS if k not in names
    )
    return metadata_payload


def ok(value: object) -> httpx.Response:
    return httpx.Response(200, json=value)


def count(n: int) -> httpx.Response:
    return ok([{"n": str(n)}])


def test_cursor_and_retries(api: Mock, metadata: dict, caplog: pytest.LogCaptureFixture) -> None:
    api.side_effect = [
        ok(metadata), count(3), ok(FIRST), httpx.Response(429, text="private"),
        ok(LAST), count(3), ok(metadata),
    ]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        result = nyc311.extract_day(resource, DAY, page_size=2)
    queries = [dict(call.args[0].url.params) for call in api.call_args_list]
    assert queries[1] == queries[-2] == {"$select": "count(*) as n", "$where": WHERE}
    assert queries[2] == {
        "$select": ",".join(SOURCE_FIELDS), "$where": WHERE,
        "$order": "created_date ASC, unique_key ASC", "$limit": "2",
    }
    assert queries[3] == queries[4]
    assert queries[3]["$where"] == WHERE + (
        " AND (created_date > '2026-12-11T00:00:00' OR "
        "(created_date = '2026-12-11T00:00:00' AND unique_key > '0008'))"
    )
    assert result.table.column("unique_key").to_pylist() == ["0007", "0008", "0010"]
    assert result.table.num_rows == result.expected_rows == 3
    assert result.pages == 2 and result.duration_seconds >= 0
    assert result.attempts == 7 and result.retries == 1 and result.retry_wait_seconds == 2.5
    assert result.closed_before_created == result.invalid_closed_date == 1
    assert "operation=page page=2 attempt=1 reason=HTTP 429" in caplog.text
    assert "private" not in caplog.text and "schema drift" in caplog.text


def test_tie_across_pages(api: Mock, metadata: dict) -> None:
    api.side_effect = [ok(metadata), count(2), ok(FIRST[:1]), ok(FIRST[1:]), count(2), ok(metadata)]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        assert nyc311.extract_day(resource, DAY, page_size=1).pages == 2
    assert "unique_key > '0007'" in api.call_args_list[3].args[0].url.params["$where"]


@pytest.mark.parametrize("rows, error", [
    ([], "Incomplete"), (FIRST[:1], "Incomplete"),
    (FIRST[::-1], "Non-increasing"), (FIRST[:1] * 2, "Duplicate"),
    (FIRST + LAST, "Invalid page"), ([None], "Invalid page"),
])
def test_invalid_page(api: Mock, metadata: dict, rows: list, error: str) -> None:
    api.side_effect = [ok(metadata), count(3), ok(rows)]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises((SocrataError, ContractError), match=error):
            nyc311.extract_day(resource, DAY, page_size=2)


@pytest.mark.parametrize("last, error", [
    (FIRST, "oversized"), (FIRST[:1], "Duplicate"),
    ([LAST[0] | {"unique_key": "0007"}], "Duplicate"),
    ([FIRST[0] | {"unique_key": "0006"}], "Non-increasing"),
])
def test_bad_continuation(api: Mock, metadata: dict, last: list, error: str) -> None:
    api.side_effect = [ok(metadata), count(3), ok(FIRST), ok(last)]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises(ContractError, match=error):
            nyc311.extract_day(resource, DAY, page_size=2)


@pytest.mark.parametrize("n, size", [(0, 1000), (50001, 1000), (101, 1), (-1, 1000)])
def test_count_guards(api: Mock, metadata: dict, n: int, size: int) -> None:
    api.side_effect = [ok(metadata), count(n)]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises((ContractError, SocrataError), match="count"):
            nyc311.extract_day(resource, DAY, page_size=size)


@pytest.mark.parametrize("change", ["count", "publication", "schema"])
def test_source_changed(api: Mock, metadata: dict, change: str) -> None:
    responses = [ok(metadata), count(2), ok(FIRST), count(3 if change == "count" else 2)]
    if change == "publication":
        metadata["rowsUpdatedAt"] += 1
    if change == "schema":
        metadata["columns"].append({"fieldName": "extra", "dataTypeName": "text"})
    api.side_effect = responses + [ok(metadata)]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises(ContractError, match="changed"):
            nyc311.extract_day(resource, DAY)
    assert api.call_args_list[2].args[0].url.params["$limit"] == "1000"


@pytest.mark.parametrize("change", ["count", "publication"])
def test_approved_empty_requires_stability(api: Mock, metadata: dict, change: str) -> None:
    final = dict(metadata)
    if change == "publication":
        final["rowsUpdatedAt"] += 1
    api.side_effect = [ok(metadata), count(0), count(int(change == "count")), ok(final)]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises(ContractError, match="changed"):
            nyc311.extract_day(resource, DAY, empty_approved_for=DAY.start)


def test_memory_limit(api: Mock, metadata: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(nyc311, "MAX_BYTES", 1)
    api.side_effect = [ok(metadata), count(2), ok(FIRST)]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises(ContractError, match="byte limit"):
            nyc311.extract_day(resource, DAY)


def test_late_response(api: Mock, metadata: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    clock = Mock(return_value=0.0)
    monkeypatch.setattr(socrata, "monotonic", clock)

    def respond(request: httpx.Request) -> httpx.Response:
        clock.return_value += 3
        return ok(metadata) if not request.url.params else count(2)

    api.side_effect = respond
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises(SocrataError, match="deadline"):
            nyc311.extract_day(resource, DAY, deadline_seconds=5)
    assert api.call_count == 2
    assert api.call_args.args[0].extensions["timeout"]["read"] == 2


def test_bad_key_configuration(api: Mock, metadata: dict) -> None:
    metadata["rowIdentifierColumnId"] = 102
    api.return_value = ok(metadata)
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises(ContractError, match="row identifier"):
            nyc311.extract_day(resource, DAY)
    api.assert_called_once()


def test_deadline(api: Mock, metadata: dict) -> None:
    api.side_effect = [ok(metadata), httpx.Response(503, headers={"Retry-After": "10"})]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        with pytest.raises(SocrataError, match="deadline"):
            nyc311.extract_day(resource, DAY, deadline_seconds=5)
    api.wait.assert_not_called()
    assert 0 < api.call_args.args[0].extensions["timeout"]["read"] <= 5
