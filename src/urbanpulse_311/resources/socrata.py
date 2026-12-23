"""Execution-scoped Socrata reads for NYC Open Data."""

import logging
import os
import random
import re
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from email.utils import parsedate_to_datetime
from math import isfinite
from time import monotonic, sleep
from typing import Any

import dagster as dg
import httpx

NYC_API_POOL = "nyc311_api"
NYC_ORIGIN = "https://data.cityofnewyork.us"
RETRYABLE = {429, 500, 502, 503, 504}
MAX_WAIT = 60


class SocrataError(RuntimeError):
    """API failure safe to display without headers or response bodies."""


@dataclass
class ReadBudget:
    """One cooperative deadline and attempt counters per extraction."""

    seconds: float = 300
    started: float = field(default_factory=lambda: monotonic(), init=False)
    attempts: int = field(default=0, init=False)
    retries: int = field(default=0, init=False)
    wait_seconds: float = field(default=0, init=False)

    def remaining(self) -> float:
        left = self.seconds - (monotonic() - self.started)
        if not isfinite(left) or left <= 0:
            raise SocrataError("Extraction deadline exceeded")
        return left


def _window(start: date, end: date) -> str:
    if type(start) is not date or type(end) is not date or end - start != timedelta(days=1):
        raise ValueError("Expected one calendar day")
    return f"created_date >= '{start}T00:00:00' AND created_date < '{end}T00:00:00'"


def _retry_after(value: str | None) -> float:
    if not value:
        return 0
    if value.isascii() and value.isdecimal():
        return float(value)
    try:
        return max(0, (parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds())
    except (ValueError, TypeError, OverflowError):
        return 0


class SocrataResource(dg.ConfigurableResource):
    """Read metadata, small samples and bounded daily pages from datasets on NYC's portal."""

    base_url: str = NYC_ORIGIN
    connect_timeout_seconds: float = 10.0
    read_timeout_seconds: float = 30.0
    max_attempts: int = 4
    backoff_base_seconds: float = 2.0
    _client: httpx.Client | None = None

    def setup_for_execution(self, context: dg.InitResourceContext) -> None:
        if self.base_url.rstrip("/") != NYC_ORIGIN:
            raise ValueError("Only the trusted NYC Open Data HTTPS origin is supported")
        if not 1 <= self.max_attempts <= 4:
            raise ValueError("max_attempts must be between 1 and 4")
        for seconds in (self.connect_timeout_seconds, self.read_timeout_seconds,
                        self.backoff_base_seconds):
            if not isfinite(seconds) or seconds <= 0:
                raise ValueError("Timeouts and backoff must be positive and finite")

        headers = {"Accept": "application/json"}
        token = os.getenv("SOCRATA_APP_TOKEN", "").strip()
        if token:
            if not token.isascii() or not token.isprintable():
                raise ValueError("Invalid Socrata token format")
            headers["X-App-Token"] = token

        self._client = httpx.Client(
            base_url=NYC_ORIGIN,
            headers=headers,
            timeout=httpx.Timeout(self.read_timeout_seconds, connect=self.connect_timeout_seconds),
            follow_redirects=False,
        )

    def teardown_after_execution(self, context: dg.InitResourceContext) -> None:
        if self._client is not None:
            self._client.close()
            self._client = None

    def _get(
        self, dataset_id: str, *, params: dict[str, str] | None = None,
        budget: ReadBudget | None = None, operation: str = "metadata", page: int = 0,
    ) -> Any:
        if not re.fullmatch("[a-z0-9]{4}-[a-z0-9]{4}", dataset_id):
            raise ValueError("Invalid Socrata dataset ID")
        if self._client is None:
            raise RuntimeError("Use an initialized Dagster resource")
        path = "api/views" if params is None else "resource"
        for attempt in range(1, self.max_attempts + 1):
            retry_after = 0.0
            timeout = self._client.timeout
            if budget is not None:
                left = budget.remaining()
                timeout = httpx.Timeout(
                    min(left, self.read_timeout_seconds),
                    connect=min(left, self.connect_timeout_seconds),
                )
                budget.attempts += 1
                budget.retries += int(attempt > 1)
            try:
                response = self._client.get(
                    f"/{path}/{dataset_id}.json", params=params, timeout=timeout
                )
                if budget is not None:
                    budget.remaining()
            except (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError) as exc:
                reason = type(exc).__name__
            except httpx.HTTPError:
                raise SocrataError("Socrata request failed") from None
            else:
                if response.status_code == 200:
                    try:
                        return response.json()
                    except ValueError:
                        raise SocrataError("Invalid Socrata JSON") from None
                reason = f"HTTP {response.status_code}"
                if response.status_code not in RETRYABLE:
                    raise SocrataError(f"Socrata returned {reason}")
                retry_after = _retry_after(response.headers.get("Retry-After"))

            if attempt == self.max_attempts:
                raise SocrataError(f"Socrata {reason} after {attempt} attempts")
            if retry_after > MAX_WAIT:
                raise SocrataError(f"Socrata {reason}: Retry-After exceeds wait budget")
            delay = self.backoff_base_seconds * 2 ** (attempt - 1)
            wait = max(retry_after, min(MAX_WAIT, delay + random.uniform(0, 1)))
            if budget is not None:
                if wait >= budget.remaining():
                    raise SocrataError("Retry exceeds extraction deadline")
                budget.wait_seconds += wait
            logging.getLogger(__name__).warning(
                "Socrata retry operation=%s page=%d attempt=%d reason=%s delay_seconds=%.3f",
                operation, page, attempt, reason, wait,
            )
            sleep(wait)

    def get_dataset_metadata(
        self, dataset_id: str, *, budget: ReadBudget | None = None
    ) -> dict[str, Any]:
        data = self._get(dataset_id, budget=budget)
        if not isinstance(data, dict) or not isinstance(data.get("columns"), list):
            raise SocrataError("Expected a metadata object with a columns list")
        return data

    def get_window_count(
        self, dataset_id: str, start: date, end: date, *, budget: ReadBudget
    ) -> int:
        result = self._get(dataset_id, operation="count", budget=budget, params={
            "$select": "count(*) as n", "$where": _window(start, end),
        })
        if (not isinstance(result, list) or len(result) != 1
                or not isinstance(result[0], dict)
                or not re.fullmatch(r"[0-9]{1,18}", str(result[0].get("n")))):
            raise SocrataError("Invalid window count")
        return int(result[0]["n"])

    def get_page(
        self, dataset_id: str, start: date, end: date, fields: tuple[str, ...],
        *, cursor: tuple[datetime, str] | None, limit: int, page: int, budget: ReadBudget,
    ) -> list[dict[str, Any]]:
        return self._ordered_page(
            dataset_id, fields, _window(start, end), "created_date", start, cursor,
            limit, page, budget,
        )

    def get_update_page(
        self, dataset_id: str, start: datetime, end: datetime, fields: tuple[str, ...],
        *, cursor: tuple[datetime, str] | None, limit: int, page: int, budget: ReadBudget,
    ) -> list[dict[str, Any]]:
        if start.utcoffset() != timedelta(0) or end.utcoffset() != timedelta(0) or end <= start:
            raise ValueError("Expected increasing UTC update bounds")
        where = f":updated_at >= '{start.isoformat().replace('+00:00', 'Z')}'"
        where += f" AND :updated_at < '{end.isoformat().replace('+00:00', 'Z')}'"
        return self._ordered_page(
            dataset_id, fields, where, ":updated_at", start, cursor, limit, page, budget,
        )

    def _ordered_page(
        self, dataset_id: str, fields: tuple[str, ...], where: str, column: str,
        start: date, cursor: tuple[datetime, str] | None, limit: int, page: int,
        budget: ReadBudget,
    ) -> list[dict[str, Any]]:
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("Expected page size from 1 to 1000")
        if not isinstance(fields, tuple) or not fields or any(
            not re.fullmatch(":?[a-zA-Z_][a-zA-Z_0-9]*", name) for name in fields
        ):
            raise ValueError("Expected explicit Socrata field names")
        if cursor is not None:
            instant, key = cursor
            if not isinstance(key, str) or not key.strip():
                raise ValueError("Invalid page cursor")
            if isinstance(start, datetime):
                if instant.utcoffset() != timedelta(0) or instant < start:
                    raise ValueError("Invalid update cursor")
            elif instant.tzinfo is not None or instant.date() != start:
                raise ValueError("Invalid page cursor")
            stamp = instant.isoformat().replace("+00:00", "Z")
            escaped = key.replace("'", "''")
            where += (
                f" AND ({column} > '{stamp}' OR "
                f"({column} = '{stamp}' AND unique_key > '{escaped}'))"
            )
        data = self._get(dataset_id, operation="page", page=page, budget=budget, params={
            "$select": ",".join(fields), "$where": where,
            "$order": f"{column} ASC, unique_key ASC", "$limit": str(limit),
        })
        if not isinstance(data, list) or len(data) > limit or any(
            not isinstance(row, dict) for row in data
        ):
            raise SocrataError("Invalid page response")
        return data

    def get_sample(
        self, dataset_id: str, fields: tuple[str, ...], limit: int = 1
    ) -> list[dict[str, Any]]:
        """Allow field names only, never arbitrary SoQL expressions or full scans."""
        if type(limit) is not int or not 1 <= limit <= 10:
            raise ValueError("Sample limit must be an integer from 1 to 10")
        if not fields or isinstance(fields, str) or any(
            not re.fullmatch(":?[a-zA-Z_][a-zA-Z_0-9]*", field) for field in fields
        ):
            raise ValueError("Expected explicit Socrata field names")
        data = self._get(dataset_id, operation="sample", params={
            "$select": ",".join(fields), "$limit": str(limit),
        })
        if not isinstance(data, list) or len(data) > limit or any(
            not isinstance(row, dict) for row in data
        ):
            raise SocrataError("Expected a bounded list of sample objects")
        return data
