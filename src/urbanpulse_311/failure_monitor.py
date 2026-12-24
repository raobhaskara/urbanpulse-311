"""Local, diagnostic-only reporting for failed NYC 311 runs."""

import json
import re
from datetime import UTC, datetime

import dagster as dg

from .jobs import NYC311_JOBS

JOBS = {job.name for job in NYC311_JOBS}
GUIDANCE = {
    "nyc311_source_profile": "Inspect source availability, schema and publication freshness.",
    "nyc311_bronze_requests": "Check the daily seal and pointer before recovering the original operation.",
    "nyc311_bronze_incremental": "Check pending.json and the SQLite ledger before retrying Bronze.",
    "nyc311_silver_requests_current": "Inspect conflicts and receipts before Silver-only recovery.",
}


@dg.run_failure_sensor(default_status=dg.DefaultSensorStatus.STOPPED)
def nyc311_run_failure_sensor(context: dg.RunFailureSensorContext) -> None:
    """Record a sanitized summary in the sensor tick log without requesting work."""
    report = failure_report(context)
    if report is not None:
        context.log.error(json.dumps(report, sort_keys=True))


def failure_report(context: dg.RunFailureSensorContext) -> dict[str, object] | None:
    """Use only known asset identities, framework metadata and fixed recovery instructions."""
    run = context.dagster_run
    selected = sorted(key.to_user_string() for key in run.asset_selection or ()
                      if key.to_user_string() in GUIDANCE)
    # Dagster scopes this sensor to the current repository. Include implicit
    # asset runs even when they fail before the first step starts.
    named = run.job_name in JOBS
    if not named and not selected and not run.job_name.startswith("__ASSET_JOB"):
        return

    steps = context.get_step_failure_events()
    failed = sorted({event.step_key for event in steps if event.step_key in GUIDANCE})
    if not named and not selected and not failed:
        return
    record = context.instance.get_run_record_by_id(run.run_id)
    end = record.end_time if record else None
    partition = context.partition_key or run.tags.get("dagster/partition", "")
    backfill = run.tags.get("dagster/backfill", "")
    failure = context.failure_event.job_failure_data
    reason = failure.failure_reason.value if failure and failure.failure_reason else "UNKNOWN"
    # Never serialize exception text, arbitrary tags, configs or row values.
    for event in steps:
        data = event.step_failure_data.user_failure_data if event.step_failure_data else None
        if event.step_key == "nyc311_silver_requests_current" and data and "conflict_count" in data.metadata:
            reason = "SILVER_CONFLICT"
    return {
        "event": "nyc311_run_failure",
        "run_id": run.run_id,
        "job": run.job_name if named or run.job_name == "__ASSET_JOB" else "asset_materialization",
        "selected_assets": selected,
        "failed_steps": failed,
        "failed_at_utc": datetime.fromtimestamp(end, UTC).isoformat() if end is not None else None,
        "partition": partition if re.fullmatch(r"\d{4}-\d{2}-\d{2}", partition) else None,
        "backfill_id": backfill if re.fullmatch(r"[a-zA-Z0-9_-]{1,36}", backfill) else None,
        "reason": reason,
        "recovery": [GUIDANCE[key] for key in failed] or ["Inspect the run events before retrying."],
        "guide": "docs/incremental-ingestion-design.md#484-recovery-matrix",
    }
