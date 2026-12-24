"""Consume promoted daily snapshots and committed incremental observations."""

from collections import Counter

import dagster as dg
import duckdb

from ..contracts.nyc311 import ContractError
from ..concurrency import SILVER_POOL
from ..io_managers.parquet import BronzeParquetIOManager
from ..storage.checkpoints import committed_updates
from ..storage.incremental import read_committed
from ..storage.silver import Batch, SilverConflict, apply_batch, initialize, processed
from .bronze_incremental import nyc311_bronze_incremental
from .bronze_requests import nyc311_bronze_requests


@dg.asset(
    group_name="silver", pool=SILVER_POOL,
    deps=[nyc311_bronze_requests, nyc311_bronze_incremental],
    required_resource_keys={"bronze_parquet"},
    kinds={"duckdb"},
)
def nyc311_silver_requests_current(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Load promoted Bronze observations, including late historical backfills."""
    manager: BronzeParquetIOManager = context.resources.bronze_parquet
    store = manager.observation_store()
    daily = list(store.current_daily())
    updates = committed_updates(store)
    if not daily and not updates:
        raise dg.Failure("No eligible Bronze observations available.", allow_retries=False)
    folder = store.root.parent.parent / "silver"
    database = folder / "nyc311.duckdb"
    for path in (folder, database, database.with_suffix(".duckdb.wal")):
        if path.is_symlink() or path.is_junction():
            raise ContractError("Redirected Silver storage path")
    folder.mkdir(exist_ok=True)
    metrics: Counter[str] = Counter()
    with duckdb.connect(str(database)) as db:
        initialize(db)

        def consume(batch: Batch) -> None:
            try:
                counts = apply_batch(db, batch, context.run.run_id)
            except SilverConflict as exc:
                raise dg.Failure(
                    description=str(exc), allow_retries=False,
                    metadata={"conflict_count": exc.count, "conflicts_recorded": exc.recorded,
                              "observation_id": batch.observation_id, "observation_type": batch.kind},
                ) from exc
            if counts is not None:
                metrics.update(counts)
                metrics["processed_observations"] += 1
                metrics[f"processed_{batch.kind}"] += 1
                context.log.info("Silver committed %s observation %s", batch.kind, batch.observation_id)

        for day, oid, digest in daily:
            if processed(db, oid, "daily", digest):
                metrics["skipped_observations"] += 1
                continue
            snapshot = store.read(day, oid)
            if snapshot.manifest_sha256 != digest:
                raise ContractError("Daily pointer and manifest digest disagree")
            consume(Batch(oid, "daily", digest, snapshot.table))
            del snapshot
        for commit in updates:
            oid, digest = commit.observation_id, commit.manifest_sha256
            if processed(db, oid, "incremental", digest):
                metrics["skipped_observations"] += 1
                continue
            consume(Batch(oid, "incremental", digest, read_committed(store, commit)))
        total = db.execute("SELECT count(*) FROM silver_311_current").fetchone()[0]
    return dg.MaterializeResult(metadata={
        "database": dg.MetadataValue.path(str(database)),
        "dagster/row_count": total,
        **{name: metrics[name] for name in (
            "processed_observations", "processed_daily", "processed_incremental",
            "skipped_observations", "rows_read", "inserted",
            "updated", "refreshed", "unchanged", "stale",
        )},
    })
