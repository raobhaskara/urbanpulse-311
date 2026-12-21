"""Initialize the launcher's SQLite instance and verify the shared NYC API limit."""

from dagster import DagsterInstance

from urbanpulse_311.resources.socrata import NYC_API_POOL


def ensure_api_pool(instance: DagsterInstance) -> None:
    storage = instance.event_log_storage
    if not storage.supports_global_concurrency_limits:
        raise RuntimeError("Instance storage does not support concurrency pools")
    granularity = instance.get_concurrency_config().pool_config.pool_granularity
    if granularity is not None and granularity.value != "op":
        raise RuntimeError("UrbanPulse requires operation-level pool enforcement")
    info = storage.get_concurrency_info(NYC_API_POOL)
    if info.limit is None:
        storage.set_concurrency_slots(NYC_API_POOL, 1)
        info = storage.get_concurrency_info(NYC_API_POOL)
    if info.limit != 1 or info.slot_count != 1:
        raise RuntimeError("Review the existing nyc311_api limit. Expected one slot.")


if __name__ == "__main__":
    with DagsterInstance.get() as instance:
        ensure_api_pool(instance)
        print(f"Verified one execution slot for {NYC_API_POOL}")
