"""Run the read-only Dagster history tool directly without a language model."""

import argparse
import json

from strands import tool

from urbanpulse_311.dagster_monitoring import (
    JOBS, read_asset_freshness, read_failed_runs, read_failure_details, read_recent_runs,
)


@tool
def get_recent_runs(limit: int = 10, job_name: str | None = None) -> dict:
    """Return recent UrbanPulse Dagster executions and latest successful incremental end time.

    Args:
        limit: Maximum number of runs to return, from 1 to 50.
        job_name: Optional exact UrbanPulse job name, for example nyc311_incremental_job.
    """
    return read_recent_runs(limit, job_name)


@tool
def get_failed_runs(lookback_days: int = 7, limit: int = 10) -> dict:
    """Find UrbanPulse failures by end time among up to 100 Dagster failure candidates.

    Args:
        lookback_days: Rolling days to inspect, from 1 to 90.
        limit: Maximum matches to return, from 1 to 50.
    """
    return read_failed_runs(lookback_days, limit)


@tool
def get_run_failure_details(run_id: str) -> dict:
    """Inspect failed steps, sanitized exception signatures and suggested checks.

    Args:
        run_id: Full Dagster run UUID returned by get_failed_runs.
    """
    return read_failure_details(run_id)


@tool
def get_asset_freshness(layer: str = "all") -> dict:
    """Report processing freshness and timestamp order for NYC 311 assets.

    Args:
        layer: all, bronze, silver or gold.
    """
    return read_asset_freshness(layer)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--job-name", choices=sorted(JOBS))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--failed", action="store_true")
    mode.add_argument("--run-id")
    mode.add_argument("--freshness", nargs="?", const="all", choices=["all", "bronze", "silver", "gold"])
    parser.add_argument("--lookback-days", type=int)
    args = parser.parse_args()
    if args.lookback_days is not None and not args.failed:
        parser.error("--lookback-days requires --failed")
    if args.job_name and (args.failed or args.run_id is not None or args.freshness):
        parser.error("--job-name is only for recent runs")
    if args.freshness:
        result = get_asset_freshness(args.freshness)
    elif args.failed:
        result = get_failed_runs(7 if args.lookback_days is None else args.lookback_days, args.limit)
    elif args.run_id is not None:
        result = get_run_failure_details(args.run_id)
    else:
        result = get_recent_runs(limit=args.limit, job_name=args.job_name)
    print(json.dumps(result, indent=2))
    raise SystemExit(int("error" in result))
