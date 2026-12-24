"""Initialize the launcher's SQLite instance and verify the NYC API and Silver writer limits."""

from dagster import DagsterInstance

from urbanpulse_311.concurrency import SILVER_POOL, WRITER_TAG, WRITER_TAGS
from urbanpulse_311.resources.socrata import NYC_API_POOL


def ensure_pools(instance: DagsterInstance) -> None:
    storage = instance.event_log_storage
    if not storage.supports_global_concurrency_limits:
        raise RuntimeError("Instance storage does not support concurrency pools")
    granularity = instance.get_concurrency_config().pool_config.pool_granularity
    if granularity is not None and granularity.value != "op":
        raise RuntimeError("UrbanPulse requires operation-level pool enforcement")
    pools = (NYC_API_POOL, SILVER_POOL)
    for pool in pools:
        if storage.get_concurrency_info(pool).limit not in (None, 1):
            raise RuntimeError(f"Review the existing {pool} limit. Expected one slot.")
    for pool in pools:
        if storage.get_concurrency_info(pool).limit is None:
            storage.set_concurrency_slots(pool, 1)
        info = storage.get_concurrency_info(pool)
        if info.limit != 1 or info.slot_count != 1:
            raise RuntimeError(f"Could not verify one slot for {pool}.")


def writer_queue_configured(instance: DagsterInstance) -> bool:
    config = instance.get_concurrency_config().run_queue_config
    expected = {"key": WRITER_TAG, "value": WRITER_TAGS[WRITER_TAG], "limit": 1}
    return config is not None and expected in (config.tag_concurrency_limits or [])


if __name__ == "__main__":
    with DagsterInstance.get() as instance:
        ensure_pools(instance)
        print(f"Verified one operation slot each for {NYC_API_POOL} and {SILVER_POOL}")
        if not writer_queue_configured(instance):
            print("WARNING: Silver writer queue limit missing. Keep automation stopped. "
                  "See docs/jobs-schedules-sensors.md before activation.")
