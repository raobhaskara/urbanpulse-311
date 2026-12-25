"""Clock-based triggers for NYC 311. Both require explicit activation."""

import os
from datetime import UTC

import dagster as dg
from dagster._core.execution.backfill import BulkActionStatus

from .assets.bronze_incremental import nyc311_bronze_incremental
from .assets.bronze_requests import nyc311_bronze_requests
from .assets.dbt_analytics import dbt_analytics
from .assets.silver_requests import nyc311_silver_requests_current
from .concurrency import WRITER_TAG, WRITER_TAGS
from .jobs import (
    nyc311_analytics_job,
    nyc311_historical_job,
    nyc311_incremental_job,
    nyc311_silver_recovery_job,
    nyc311_source_health_job,
)

WRITER_JOBS = {
    nyc311_analytics_job.name,
    nyc311_historical_job.name,
    nyc311_incremental_job.name,
    nyc311_silver_recovery_job.name,
}
WRITER_ASSETS = {
    *dbt_analytics.keys,
    nyc311_bronze_requests.key,
    nyc311_bronze_incremental.key,
    nyc311_silver_requests_current.key,
}
ACTIVE = [
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.STARTING,
    dg.DagsterRunStatus.STARTED,
    dg.DagsterRunStatus.SUSPENDED,
    dg.DagsterRunStatus.CANCELING,
]


def active_writer(instance: dg.DagsterInstance) -> dg.SkipReason | None:
    """Direct asset launches can use Dagster's implicit job."""
    for run in instance.get_runs(filters=dg.RunsFilter(statuses=ACTIVE)):
        if (run.job_name in WRITER_JOBS or WRITER_ASSETS.intersection(run.asset_selection or ())
                or run.tags.get(WRITER_TAG) == WRITER_TAGS[WRITER_TAG]):
            return dg.SkipReason(f"NYC 311 writer {run.run_id} is {run.status.value}.")
    # Native backfills can be between partition runs when the tick fires.
    for status in (BulkActionStatus.REQUESTED, BulkActionStatus.CANCELING, BulkActionStatus.FAILING):
        if instance.get_backfills(status=status, limit=1):
            return dg.SkipReason("Backfill in progress. Wait for completion.")
    return None


def build_schedules() -> tuple[dg.ScheduleDefinition, ...]:
    """Read configuration when the component builds the code location."""
    maintenance = os.getenv("NYC311_INCREMENTAL_MAINTENANCE", "false").strip().lower()
    if maintenance not in {"true", "false"}:
        raise ValueError("NYC311_INCREMENTAL_MAINTENANCE must be true or false")

    health = dg.ScheduleDefinition(
        name="nyc311_source_health_schedule",
        job=nyc311_source_health_job,
        cron_schedule=os.getenv("NYC311_HEALTH_CRON", "30 */6 * * *").strip(),
        execution_timezone="UTC",
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )

    @dg.schedule(
        name="nyc311_incremental_schedule",
        job=nyc311_incremental_job,
        cron_schedule=os.getenv("NYC311_INCREMENTAL_CRON", "0 */2 * * *").strip(),
        execution_timezone="UTC",
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )
    def incremental(context: dg.ScheduleEvaluationContext) -> dg.RunRequest | dg.SkipReason:
        if maintenance == "true":
            return dg.SkipReason("NYC 311 incremental maintenance is active.")
        busy = active_writer(context.instance)
        if busy:
            return busy
        tick = context.scheduled_execution_time.astimezone(UTC).isoformat()
        return dg.RunRequest(
            run_key=f"nyc311_incremental:{tick}",
            tags={**WRITER_TAGS, "urbanpulse/workload": "incremental", "urbanpulse/scheduled_utc": tick},
        )

    return health, incremental
