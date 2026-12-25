"""Preview or launch one bounded NYC 311 Bronze-to-Silver asset backfill."""

import argparse
from calendar import monthrange
from datetime import UTC, date, datetime
from typing import Any

import httpx

from .concurrency import SILVER_POOL
from .partitions import nyc311_daily_partitions
from .resources.socrata import NYC_API_POOL
from .runtime import dagster_graphql_url

BRONZE = "nyc311_bronze_requests"
SILVER = "nyc311_silver_requests_current"
INITIAL_DAYS = 90

PREFLIGHT = """
query CheckBackfill($assets: [AssetKeyInput!]!, $pool: String!, $silverPool: String!) {
  assetNodes(assetKeys: $assets) { assetKey { path } }
  instance {
    poolConfig { poolGranularity }
    silverLimit: concurrencyLimit(concurrencyKey: $silverPool) {
      slotCount activeSlotCount pendingStepCount
    }
    concurrencyLimit(concurrencyKey: $pool) {
      slotCount activeSlotCount pendingStepCount
    }
  }
}
"""
LAUNCH = """
mutation StartBackfill($params: LaunchBackfillParams!) {
  launchPartitionBackfill(backfillParams: $params) {
    __typename
    ... on LaunchBackfillSuccess { backfillId }
    ... on PythonError { message }
  }
}
"""


def completed_days(now: datetime, month: str | None = None) -> list[str]:
    """The Dagster calendar determines the New York midnight boundary, including DST."""
    if now.utcoffset() is None:
        raise ValueError("Expected a timezone-aware clock")
    available = nyc311_daily_partitions.get_partition_keys(current_time=now)
    if month is None:
        if len(available) < INITIAL_DAYS:
            raise ValueError("Fewer than 90 completed days available")
        return list(available[-INITIAL_DAYS:])
    try:
        first = date.fromisoformat(month + "-01")
    except ValueError:
        raise ValueError("Expected a calendar month in YYYY-MM format") from None
    if first.isoformat()[:7] != month:
        raise ValueError("Expected a calendar month in YYYY-MM format")
    keys = [key for key in available if key.startswith(month + "-")]
    if not keys:
        raise ValueError("Month outside the completed partition calendar")
    if len(keys) != monthrange(first.year, first.month)[1]:
        raise ValueError("Only complete historical months can be requested")
    return keys


def _query(client: httpx.Client, query: str, variables: dict[str, Any]) -> dict:
    response = client.post(dagster_graphql_url(), json={"query": query, "variables": variables})
    response.raise_for_status()
    result = response.json()
    if result.get("errors") or not result.get("data"):
        raise RuntimeError(f"Dagster GraphQL request failed: {result.get('errors')}")
    return result["data"]


def launch(client: httpx.Client, keys: list[str]) -> str:
    """Submit one native Dagster backfill. Never retry a possibly accepted mutation."""
    if not keys or len(keys) > INITIAL_DAYS or sorted(set(keys)) != keys:
        raise ValueError("Expected 1-90 ordered, distinct partitions")
    assets = [{"path": [key]} for key in (BRONZE, SILVER)]
    state = _query(client, PREFLIGHT, {"assets": assets, "pool": NYC_API_POOL, "silverPool": SILVER_POOL})
    if sorted(node["assetKey"]["path"] for node in state["assetNodes"]) != [[BRONZE], [SILVER]]:
        raise RuntimeError("Reload the local Dagster project with both Bronze and Silver")
    instance = state["instance"]
    if (instance.get("poolConfig") or {}).get("poolGranularity") not in (None, "op"):
        raise RuntimeError("Expected operation-level pool enforcement")
    for key in ("concurrencyLimit", "silverLimit"):
        pool = instance.get(key)
        if not pool or pool["slotCount"] != 1 or pool["activeSlotCount"] or pool["pendingStepCount"]:
            raise RuntimeError(f"Expected one idle operation slot for {key}")
    params = {
        "assetSelection": assets,
        "partitionNames": keys,
        "title": f"NYC 311 {keys[0]} through {keys[-1]} with Silver",
        "runConfigData": {},
    }
    result = _query(client, LAUNCH, {"params": params})["launchPartitionBackfill"]
    if result["__typename"] != "LaunchBackfillSuccess" or not result.get("backfillId"):
        raise RuntimeError(result.get("message") or result["__typename"])
    return result["backfillId"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", help="Complete YYYY-MM instead of the last 90 completed days")
    parser.add_argument("--launch", action="store_true", help="Submit to local Dagster on port 3000")
    args = parser.parse_args()
    try:
        keys = completed_days(datetime.now(UTC), args.month)
    except ValueError as exc:
        parser.error(str(exc))
    print(f"{keys[0]} through {keys[-1]} inclusive (America/New_York)")
    print(f"{len(keys)} immutable daily Bronze runs followed by one Silver run")
    if not args.launch:
        print("Preview only. No runs submitted.")
        return
    try:
        with httpx.Client(timeout=45, trust_env=False) as client:
            backfill_id = launch(client, keys)
    except (httpx.HTTPError, RuntimeError, ValueError) as exc:
        parser.exit(1, f"{exc}\nCheck Dagster backfills before resubmitting.\n")
    print(f"Submitted backfill {backfill_id}. Monitor completion in Dagster.")


if __name__ == "__main__":
    main()
