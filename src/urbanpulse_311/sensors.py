"""Read-only discovery of pending Silver work."""

import json
import os
import re
from hashlib import sha256

import dagster as dg
import duckdb

from .concurrency import WRITER_TAGS
from .contracts.nyc311 import ContractError
from .jobs import nyc311_silver_recovery_job
from .schedules import active_writer
from .storage.checkpoints import committed_updates
from .storage.observations import ObservationStore, _id, _ordinary

Pending = dict[str, tuple[str, str]]
RECEIPTS_SQL = (
    "SELECT observation_id, observation_type, manifest_sha256\n"
    "FROM silver_processed_observations"
)


def pending_observations(store: ObservationStore, *, pause_on_conflict: bool = True) -> Pending | dg.SkipReason:
    """Compare identity metadata only. Silver verifies payloads at execution."""
    root = store.root.parent.parent
    pending: Pending = {}

    def add(oid: str, kind: str, digest: str) -> None:
        if _id(oid) in pending or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ContractError("Invalid or duplicate Bronze observation identity")
        pending[oid] = (kind, digest)

    for _, oid, digest in store.current_daily():
        add(oid, "daily", digest)
    for commit in committed_updates(store):
        add(commit.observation_id, "incremental", commit.manifest_sha256)

    folder = _ordinary(root / "silver")
    database = _ordinary(folder / "nyc311.duckdb")
    _ordinary(database.with_suffix(".duckdb.wal"))
    if not database.exists():
        if folder.exists():
            raise ContractError("Silver directory exists without its database. Check backups.")
        return pending

    with duckdb.connect(str(database), read_only=True) as db:
        if pause_on_conflict and db.execute("""
            SELECT 1 FROM silver_311_conflicts WHERE resolution_status = 'OPEN' LIMIT 1
        """).fetchone():
            return dg.SkipReason("Open Silver conflict. Investigate before manual recovery.")
        rows = db.execute(RECEIPTS_SQL).fetchall()
    for oid, kind, digest in rows:
        if oid not in pending and kind == "daily":
            # A formerly promoted daily snapshot can still have a valid receipt.
            continue
        if pending.get(oid) != (kind, digest):
            raise ContractError("Silver receipt and Bronze history disagree. Check backups.")
        del pending[oid]
    return pending


@dg.sensor(
    job=nyc311_silver_recovery_job,
    minimum_interval_seconds=300,
    default_status=dg.DefaultSensorStatus.STOPPED,
    required_resource_keys={"bronze_parquet"},
)
def nyc311_silver_catchup_sensor(context: dg.SensorEvaluationContext) -> dg.RunRequest | dg.SkipReason:
    """Request one Silver-only run for all eligible observations without receipts."""
    if os.getenv("NYC311_INCREMENTAL_MAINTENANCE", "false").strip().lower() != "false":
        return dg.SkipReason("NYC 311 maintenance is active.")
    instance = context.instance
    busy = active_writer(instance)
    if busy:
        return busy
    store = context.resources.bronze_parquet.observation_store()
    if store._path("incremental", "pending.json").exists():
        return dg.SkipReason("Recover pending incremental publication first.")
    try:
        pending = pending_observations(store)
    except (duckdb.IOException, duckdb.ConnectionException) as exc:
        if any(word in str(exc).lower() for word in ("lock", "different configuration", "another process")):
            return dg.SkipReason("Silver database busy. Retry on the next tick.")
        raise
    if isinstance(pending, dg.SkipReason):
        return pending
    if not pending:
        return dg.SkipReason("No pending Silver observations.")
    last = instance.get_runs(filters=dg.RunsFilter(job_name=nyc311_silver_recovery_job.name), limit=1)
    if last and last[0].status in (dg.DagsterRunStatus.FAILURE, dg.DagsterRunStatus.CANCELED):
        return dg.SkipReason("Last Silver recovery failed or was canceled. Recover manually.")
    payload = json.dumps(pending, sort_keys=True, separators=(",", ":")).encode()
    return dg.RunRequest(
        run_key="nyc311_silver_catchup:" + sha256(payload).hexdigest(),
        tags={**WRITER_TAGS, "urbanpulse/workload": "silver_recovery", "urbanpulse/pending_count": str(len(pending))},
    )
