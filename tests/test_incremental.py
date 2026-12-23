"""Offline Socrata update scans using the real HTTP client with a mock transport."""

from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import httpx
import pytest

from urbanpulse_311.contracts.nyc311 import ContractError
from urbanpulse_311.extraction.incremental import extract_updates
from urbanpulse_311.resources.socrata import SocrataError, SocrataResource
from urbanpulse_311.storage.checkpoints import Checkpoints, Scan

FLOOR = datetime(2026, 12, 15, tzinfo=UTC)
HIGH = datetime(2026, 12, 20, 10, tzinfo=UTC)
PLAN = Scan(FLOOR, 1, HIGH, 60)
STAMP = "2026-12-20T09:00:00Z"


def row(key, stamp=STAMP):
    return {"unique_key": key, "created_date": "2020-01-01T12:00:00",
            ":updated_at": stamp, "incident_zip": "00021"}


def run(api, responses, stage=None, plan=PLAN, **kwargs):
    api.side_effect = [
        httpx.Response(value) if isinstance(value, int) else httpx.Response(200, json=value)
        for value in responses
    ]
    with SocrataResource().process_config_and_initialize_cm() as resource:
        return extract_updates(resource, plan, stage or Mock(), end=HIGH + timedelta(hours=1), **kwargs)


def test_ties_short_pages_retry_and_terminal_empty(api, published):
    latest = "2026-12-20T10:07:04.123456+00:00"
    batches = []
    result = run(api, [published, [row("001"), row("002")], 503, [row("003")],
                       [row("000", latest)], [], published], batches.append,
                 page_size=2, max_pages=3, max_rows=4)
    assert result.source_max == datetime.fromisoformat(latest)
    assert (result.data_pages, result.rows, result.attempts, result.retries) == (3, 4, 7, 1)
    assert batches[-1].to_pylist()[0][":updated_at"] == latest
    assert batches[0].to_pylist()[0]["unique_key"] == "001"
    queries = [call.args[0].url.params for call in api.call_args_list[1:-1]]
    assert queries[0]["$where"] == f":updated_at >= '{STAMP}' AND :updated_at < '2026-12-20T11:00:00Z'"
    assert queries[1] == queries[2]
    assert "unique_key > '002'" in queries[1]["$where"]
    assert "unique_key > '003'" in queries[3]["$where"]
    assert "10:07:04.123456Z" in queries[-1]["$where"]
    for query in queries:
        assert query["$order"] == ":updated_at ASC, unique_key ASC"
        assert query["$limit"] == "2"
        assert "created_date" not in query["$where"]
        assert ":updated_at < '2026-12-20T11:00:00Z'" in query["$where"]


def test_empty_first_scan(api, published):
    sink = Mock()
    result = run(api, [published, [], published], sink, Scan(FLOOR, 0, None, 60))
    assert result.source_max is None and result.rows == result.data_pages == 0
    sink.assert_not_called()
    assert api.call_args_list[1].args[0].url.params["$where"] == (
        ":updated_at >= '2026-12-15T00:00:00Z' AND :updated_at < '2026-12-20T11:00:00Z'"
    )


@pytest.mark.parametrize("bad", [
    row("002", "2026-12-20T11:00:00Z"), row("002", "2026-12-20T11:00:01Z"),
    row("001"), row("000"), row("001", "2026-12-20T10:30:00Z"),
    row("002", "2026-12-20T08:59:59Z"), row("002", "2026-12-20T10:00:00"),
    row("002", "2026-12-20T10:00:00.1234567Z"), row(""), dict(row("002"), status=42),
])
def test_invalid_second_page(api, published, bad):
    with pytest.raises(ContractError):
        run(api, [published, [row("001")], [bad]])


@pytest.mark.parametrize("limits", [{"max_pages": 1}, {"max_rows": 1}, {"max_bytes": 1}])
def test_no_truncated_success(api, published, limits):
    with pytest.raises(ContractError, match="limit"):
        run(api, [published, [row("001")], [row("002")]], **limits)


def test_changed_marker_preserves_checkpoint(tmp_path, api, published):
    store = Checkpoints(tmp_path, FLOOR)
    plan = store.plan()
    changed = dict(published, rowsUpdatedAt=published["rowsUpdatedAt"] + 1)
    with pytest.raises(ContractError, match="Publication"):
        run(api, [published, [row("001")], [], changed], plan=plan)
    assert store.plan() == plan


def test_retry_exhaustion(api, published):
    with pytest.raises(SocrataError):
        run(api, [published, [row("001")], 503, 503, 503, 503])
    assert api.call_count == 6


def test_deadline_includes_staging(api, published, monkeypatch):
    clock = Mock(return_value=0)
    monkeypatch.setattr("urbanpulse_311.resources.socrata.monotonic", clock)
    with pytest.raises(SocrataError, match="deadline"):
        run(api, [published, [row("001")]], lambda _: setattr(clock, "return_value", 301))


def test_overlap_only_and_escaping(api, published):
    result = run(api, [published, [row("0'01")], [], published])
    assert result.source_max == HIGH - timedelta(hours=1)
    assert "unique_key > '0''01'" in api.call_args_list[2].args[0].url.params["$where"]
