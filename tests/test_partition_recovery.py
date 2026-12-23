"""Exercise partition recovery and pool contention with temporary SQLite storage."""

import json
import runpy
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from pathlib import Path
from time import monotonic, sleep
from unittest.mock import Mock
from uuid import uuid4

import dagster as dg
import httpx
import pyarrow.parquet as pq
import pytest

from urbanpulse_311.contracts.observation import OBSERVATION_KEY
from urbanpulse_311.definitions import defs
from urbanpulse_311.resources.socrata import NYC_API_POOL

BRONZE = "nyc311_bronze_requests"
PROFILE = "nyc311_source_profile"
INIT = Path(__file__).parents[1] / "scripts/initialize_instance.py"


@pytest.fixture
def local(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[dg.DagsterInstance]:
    monkeypatch.setenv("URBANPULSE_DATA_ROOT", str(tmp_path / "data"))
    home = tmp_path / "instance"
    home.mkdir()
    with dg.DagsterInstance.local_temp(str(home)) as instance:
        initialize = runpy.run_path(str(INIT))["ensure_api_pool"]
        initialize(instance)
        initialize(instance)
        yield instance


def test_preserve_explicit_limit(local: dg.DagsterInstance) -> None:
    storage = local.event_log_storage
    storage.set_concurrency_slots(NYC_API_POOL, 2)
    with pytest.raises(RuntimeError, match="existing"):
        runpy.run_path(str(INIT))["ensure_api_pool"](local)
    assert storage.get_concurrency_info(NYC_API_POOL).limit == 2


def test_profile_waits_for_bronze_slot(
    local: dg.DagsterInstance, api: Mock, published: dict, sample_payload: list[dict],
) -> None:
    project = defs()
    storage = local.event_log_storage
    holder = str(uuid4())
    assert storage.claim_concurrency_slot(NYC_API_POOL, holder, BRONZE, 0).is_claimed

    def release_when_waiting() -> bool:
        try:
            deadline = monotonic() + 15
            while monotonic() < deadline:
                info = storage.get_concurrency_info(NYC_API_POOL)
                if any(step.run_id != holder for step in info.pending_steps):
                    api.assert_not_called()
                    return True
                sleep(0.05)
            return False
        finally:
            storage.free_concurrency_slot_for_step(holder, BRONZE)

    api.side_effect = [httpx.Response(200, json=item) for item in (published, sample_payload)]
    with ThreadPoolExecutor(max_workers=1) as executor:
        waiting = executor.submit(release_when_waiting)
        run = dg.materialize(
            list(project.assets), resources=project.resources, selection=[PROFILE], instance=local,
        )
        assert waiting.result() and run.success and api.call_count == 2
    info = storage.get_concurrency_info(NYC_API_POOL)
    assert not info.pending_steps and not info.claimed_slots


def test_recover_one_of_seven_days(
    local: dg.DagsterInstance, api: Mock, published: dict, tmp_path: Path,
) -> None:
    project = defs()
    folder = tmp_path / "data/bronze/erm2-nwe9"
    failed = "2024-12-14"
    keys = [f"2024-12-{day}" for day in range(11, 18)]

    def materialize(key: str, fail: bool = False) -> str:
        row = {"unique_key": key.replace("-", ""), "created_date": key + "T12:00:00",
               ":updated_at": "2024-12-18T00:00:00Z"}
        count = [{"n": "1"}]
        payloads = [published, count, []] if fail else [published, count, [row], count, published]
        api.side_effect = [httpx.Response(200, json=item) for item in payloads]
        run = dg.materialize(
            list(project.assets), resources=project.resources, instance=local,
            selection=[BRONZE], partition_key=key, raise_on_error=not fail,
        )
        assert run.success == (not fail)
        events = run.asset_materializations_for_node(BRONZE)
        if fail:
            assert not events and "Incomplete" in str(run.failure_data_for_node(BRONZE).error)
        else:
            assert [event.partition for event in events] == [key]
        assert not list(folder.rglob("*.lock")) and not list(folder.rglob("*.tmp"))
        return run.run_id

    def hashes() -> dict[str, str]:
        return {p.parent.parent.name: sha256(p.read_bytes()).hexdigest() for p in folder.rglob("*.parquet")}

    runs = {key: materialize(key, key == failed) for key in keys}
    before = hashes()
    assert set(before) == {key for key in keys if key != failed}
    recovered = materialize(failed)
    assert recovered != runs[failed]
    after = hashes()
    assert len(after) == 7 and before.items() <= after.items()
    for key in keys:
        table = pq.read_table(next((folder / "daily" / key).glob("*/part-00000.parquet")))
        observed = json.loads(table.schema.metadata[OBSERVATION_KEY])
        assert observed["partition_key"] == key
        assert observed["dagster_run_id"] == (recovered if key == failed else runs[key])
    assert api.call_count == 38
