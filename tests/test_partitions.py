"""Exercise the native Dagster calendar without a live clock, instance or API."""

from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from urbanpulse_311.partitions import nyc311_daily_partitions as days


def test_first_completed_day() -> None:
    midnight = datetime(2020, 1, 2, 5, tzinfo=UTC)
    assert not days.get_partition_keys(current_time=midnight - timedelta(seconds=1))
    assert list(days.get_partition_keys(current_time=midnight)) == ["2020-01-01"]


@pytest.mark.parametrize(("now", "latest"), [
    (datetime(2026, 12, 20, 4, 59, 59, tzinfo=UTC), "2026-12-18"),
    (datetime(2026, 12, 20, 5, tzinfo=UTC), "2026-12-19"),
    (datetime(2026, 7, 20, 3, 59, 59, tzinfo=UTC), "2026-07-18"),
    (datetime(2026, 7, 20, 4, tzinfo=UTC), "2026-07-19"),
])
def test_only_completed_new_york_days(now: datetime, latest: str) -> None:
    keys = days.get_partition_keys(current_time=now)
    assert keys[0] == "2020-01-01"
    assert keys[-1] == latest
    assert "2019-12-31" not in keys
    assert all(key < now.astimezone(ZoneInfo("America/New_York")).date().isoformat() for key in keys)


@pytest.mark.parametrize(("key", "following", "hours"), [
    ("2024-02-28", "2024-02-29", 24),
    ("2024-02-29", "2024-03-01", 24),
    ("2026-03-08", "2026-03-09", 23),
    ("2026-11-01", "2026-11-02", 25),
    ("2026-12-11", "2026-12-12", 24),
    ("2025-12-31", "2026-01-01", 24),
])
def test_half_open_calendar_window(key: str, following: str, hours: int) -> None:
    window = days.time_window_for_partition_key(key)
    assert days.timezone == "America/New_York"
    assert window.start.strftime("%Y-%m-%dT%H:%M:%S") == f"{key}T00:00:00"
    assert window.end.strftime("%Y-%m-%dT%H:%M:%S") == f"{following}T00:00:00"
    assert window.end == days.time_window_for_partition_key(following).start
    # Local clock arithmetic hides the offset change across a DST transition.
    elapsed = window.end.astimezone(UTC) - window.start.astimezone(UTC)
    assert elapsed == timedelta(hours=hours)
