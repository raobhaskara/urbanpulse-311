"""Offline checks for the NYC 311 contract and Dagster asset."""

from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import dagster as dg
import pytest

from urbanpulse_311.assets import source_profile as asset
from urbanpulse_311.contracts.nyc311 import ContractError, validate_metadata
from urbanpulse_311.resources.socrata import SocrataError, SocrataResource

PUBLISHED = datetime(2026, 1, 1, tzinfo=UTC)
NOW = PUBLISHED + timedelta(hours=8)


@pytest.fixture
def api(monkeypatch: pytest.MonkeyPatch, metadata_payload: dict, sample_payload: list) -> Mock:
    monkeypatch.delenv("SOCRATA_APP_TOKEN", raising=False)
    monkeypatch.setattr(asset, "_utc_now", lambda: NOW)
    fake = Mock()
    fake.metadata.return_value = metadata_payload
    fake.sample.return_value = sample_payload
    monkeypatch.setattr(SocrataResource, "get_dataset_metadata", fake.metadata)
    monkeypatch.setattr(SocrataResource, "get_sample", fake.sample)
    return fake


def profile(**thresholds: int) -> dg.MaterializeResult:
    with dg.build_asset_context() as context:
        return asset.nyc311_source_profile(
            context, config=asset.ProfileConfig(**thresholds), socrata=SocrataResource()
        )


def test_profile_metadata(api: Mock, metadata_payload: dict) -> None:
    metadata_payload["columns"].extend([
        {"fieldName": "new_column", "dataTypeName": "text"},
        {"fieldName": ":@computed_region_test", "dataTypeName": "number"},
    ])
    result = profile()
    api.metadata.assert_called_once_with("erm2-nwe9")
    api.sample.assert_called_once_with(
        "erm2-nwe9", ("unique_key", "created_date", ":updated_at"), limit=1
    )
    assert isinstance(result, dg.MaterializeResult)
    values = {key: item.value for key, item in result.metadata.items()}
    assert values["business_column_count"] == 10
    assert values["required_column_count"] == 9
    assert values["primary_key"] == "unique_key"
    assert values["publication_age_hours"] == 8.0
    assert values["publication_timestamp"] == PUBLISHED.timestamp()
    assert values["profiled_at"] == NOW.timestamp()
    assert values["freshness_status"] == "HEALTHY"
    assert values["sample_size"] == 1
    assert values["system_timestamp_available"] is True
    assert "000001" not in str(values)
    assert asset.nyc311_source_profile.op.retry_policy.max_retries == 0


@pytest.mark.parametrize(("seconds", "expected"), [
    (-300, "HEALTHY"), (36 * 3600, "HEALTHY"),
    (36 * 3600 + 1, "WARNING"), (48 * 3600, "WARNING"),
])
def test_age_boundaries(metadata_payload: dict, seconds: int, expected: str) -> None:
    now = PUBLISHED + timedelta(seconds=seconds)
    profile_data = validate_metadata(metadata_payload, now=now)
    assert profile_data.freshness == expected
    assert profile_data.age_hours >= 0


@pytest.mark.parametrize("timestamp", [
    None, "yesterday", True, 10**30,
    int(NOW.timestamp()) + 301, int(NOW.timestamp()) - 48 * 3600 - 1,
])
def test_bad_publication_fails_before_probe(
    api: Mock, metadata_payload: dict, timestamp: object
) -> None:
    metadata_payload["rowsUpdatedAt"] = timestamp
    with pytest.raises(dg.Failure) as error:
        profile()
    assert error.value.metadata["stage"].value == "source contract"
    api.sample.assert_not_called()


@pytest.mark.parametrize(("field", "value"), [
    ("id", "wrong"), ("rowIdentifierColumnId", None),
    ("rowIdentifierColumnId", 102), ("rowIdentifierColumnId", 999),
])
def test_invalid_identity(api: Mock, metadata_payload: dict, field: str, value: object) -> None:
    metadata_payload[field] = value
    with pytest.raises(dg.Failure):
        profile()
    api.sample.assert_not_called()


def test_column_id_can_change(metadata_payload: dict) -> None:
    metadata_payload["rowIdentifierColumnId"] = 900
    metadata_payload["columns"][0]["id"] = 900
    validate_metadata(metadata_payload, now=NOW)


def test_missing_optional_value_column(api: Mock, metadata_payload: dict) -> None:
    metadata_payload["columns"].pop(2)
    with pytest.raises(dg.Failure, match="closed_date"):
        profile()
    api.sample.assert_not_called()


def test_key_type_change(api: Mock, metadata_payload: dict) -> None:
    metadata_payload["columns"][0]["dataTypeName"] = "number"
    with pytest.raises(dg.Failure, match="unique_key"):
        profile()


def test_custom_policy(api: Mock) -> None:
    assert profile(warning_hours=6).metadata["freshness_status"].value == "WARNING"
    with pytest.raises(dg.Failure, match="warning_hours"):
        profile(warning_hours=48)


@pytest.mark.parametrize(("field", "value"), [
    ("unique_key", " "), ("unique_key", 1), ("created_date", "invalid"),
    (":updated_at", None), (":updated_at", "2026-01-01T00:00:00"),
])
def test_invalid_sample(api: Mock, sample_payload: list, field: str, value: object) -> None:
    if value is None:
        del sample_payload[0][field]
    else:
        sample_payload[0][field] = value
    with pytest.raises(dg.Failure, match=field):
        profile()


def test_empty_sample(api: Mock) -> None:
    api.sample.return_value = []
    with pytest.raises(dg.Failure, match="one sample row"):
        profile()


@pytest.mark.parametrize("method", ["metadata", "sample"])
def test_exhausted_resource_error(api: Mock, method: str) -> None:
    request = getattr(api, method)
    request.side_effect = SocrataError("HTTP 503 after 4 attempts")
    with pytest.raises(dg.Failure, match="503") as error:
        profile()
    assert error.value.allow_retries is False
    request.assert_called_once()
