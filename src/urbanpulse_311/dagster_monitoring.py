"""Read-only local Dagster GraphQL queries shared by dashboard and diagnostic tools."""

from datetime import UTC, datetime, timedelta
from uuid import UUID

import httpx

from urbanpulse_311.failure_guidance import GUIDANCE, classify_exception
from urbanpulse_311.runtime import dagster_graphql_url

GOLD = ("stg_311_requests", "fct_311_requests", "mart_daily_requests",
        "mart_borough_summary", "mart_agency_performance")
SILVER = "nyc311_silver_requests_current"
BRONZE = "nyc311_bronze_incremental"
STALE_AFTER_HOURS = 48
ASSETS = {*GOLD, SILVER, BRONZE, "nyc311_source_profile", "nyc311_bronze_requests"}
JOBS = {
    "nyc311_source_health_job": "Source health",
    "nyc311_historical_job": "Historical",
    "nyc311_incremental_job": "Incremental",
    "nyc311_silver_recovery_job": "Silver recovery",
    "nyc311_quality_job": "Quality",
    "nyc311_analytics_job": "Gold analytics",
}

HEALTH_QUERY = """
query Dashboard {
  recent: runsOrError(limit: 50) {
    ... on Runs { results { jobName status creationTime startTime endTime assetSelection { path } } }
  }
  ingestion: runsOrError(limit: 1, filter: {pipelineName: "nyc311_incremental_job", statuses: [SUCCESS]}) {
    ... on Runs { results { endTime } }
  }
  analytics: runsOrError(limit: 1, filter: {pipelineName: "nyc311_analytics_job", statuses: [SUCCESS]}) {
    ... on Runs { results { endTime } }
  }
  bronze: assetNodeOrError(assetKey: {path: ["nyc311_bronze_incremental"]}) {
    ... on AssetNode { assetMaterializations(limit: 25) {
      timestamp metadataEntries { label ... on TextMetadataEntry { text } }
    } }
  }
  assetNodes { assetKey { path } assetMaterializations(limit: 1) { timestamp } }
}
"""


RECENT_QUERY = """
query RecentRuns($filter: RunsFilter, $limit: Int!) {
  recent: runsOrError(filter: $filter, limit: $limit) {
    ... on Runs {
      results { runId jobName status creationTime startTime endTime assetSelection { path } }
    }
  }
  ingestion: runsOrError(limit: 1, filter: {pipelineName: "nyc311_incremental_job", statuses: [SUCCESS]}) {
    ... on Runs { results { endTime } }
  }
}
"""


def query(document: str, variables: dict | None = None, *, strict: bool = False) -> dict:
    body = {"query": document}
    if variables is not None:
        body["variables"] = variables
    with httpx.Client(timeout=6, trust_env=False) as client:
        response = client.post(dagster_graphql_url(), json=body)
        response.raise_for_status()
        payload = response.json()
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), dict):
        raise ValueError("Dagster response unavailable")
    if strict and payload.get("errors"):
        raise ValueError("Incomplete Dagster response")
    return payload["data"]


def timestamp(value, *, milliseconds=False):
    if value is None:
        return None
    return datetime.fromtimestamp(float(value) / (1000 if milliseconds else 1), UTC)


def recent_runs(records, *, details=False):
    if records is None:
        return None
    runs = []
    for record in records:
        name = record["jobName"]
        job = JOBS.get(name)
        if name.startswith("__ASSET_JOB") and any(
            "/".join(key["path"]) in ASSETS for key in record.get("assetSelection") or []
        ):
            job = "Asset selection"
        if not job:
            continue
        start, end = record.get("startTime"), record.get("endTime")
        elapsed = end - start if start is not None and end is not None and end >= start else None
        if details:
            runs.append({
                "run_id": record["runId"], "job_name": name if name in JOBS else "asset_selection",
                "status": record["status"], "submitted_utc": timestamp(record["creationTime"]).isoformat(),
                "started_utc": timestamp(start).isoformat() if start is not None else None,
                "ended_utc": timestamp(end).isoformat() if end is not None else None,
                "duration_seconds": elapsed,
            })
            continue
        runs.append({"Job": job, "Status": record["status"],
                     "Submitted (UTC)": timestamp(record["creationTime"]),
                     "Duration (s)": elapsed})
    return runs


FAILURE_QUERY = """
query Failures($filter: RunsFilter!, $limit: Int!, $details: Boolean!) {
  failures: runsOrError(filter: $filter, limit: $limit) {
    ... on Runs {
      results {
        runId jobName status creationTime startTime endTime assetSelection { path }
        stepStats @include(if: $details) { stepKey status }
      }
    }
  }
}
"""

READ_ERRORS = (httpx.HTTPError, ValueError, TypeError, KeyError, AttributeError, OSError, OverflowError)


def _failures(filters: dict, *, details: bool) -> list[dict]:
    variables = {"filter": {**filters, "statuses": ["FAILURE"]},
                 "limit": 1 if details else 101, "details": details}
    records = query(FAILURE_QUERY, variables, strict=True)["failures"]["results"]
    if not isinstance(records, list):
        raise ValueError("Missing failure history")
    return records


def read_failed_runs(lookback_days: int = 7, limit: int = 10) -> dict:
    """Use update time to find candidates, then check actual completion times."""
    if type(lookback_days) is not int or not 1 <= lookback_days <= 90:
        return {"error": "Choose a lookback from 1 to 90 days."}
    if type(limit) is not int or not 1 <= limit <= 50:
        return {"error": "Choose a limit from 1 to 50."}
    now = datetime.now(UTC)
    since = now - timedelta(days=lookback_days)
    try:
        records = _failures({"updatedAfter": since.timestamp()}, details=False)
        runs = []
        missing = 0
        for row in recent_runs(records[:100], details=True):
            if row["status"] != "FAILURE":
                continue
            row["run_id"] = str(UUID(row["run_id"]))
            if row["ended_utc"] is None:
                missing += 1
            elif since <= datetime.fromisoformat(row["ended_utc"]) <= now:
                runs.append(row)
        runs.sort(key=lambda row: datetime.fromisoformat(row["ended_utc"]), reverse=True)
        return {"since_utc": since.isoformat(), "read_at_utc": now.isoformat(),
                "runs": runs[:limit], "missing_end_times": missing,
                "scan_truncated": len(records) > 100, "more_matches": len(runs) > limit}
    except READ_ERRORS:
        return {"error": "Dagster failure history unavailable. Check the GraphQL endpoint."}


EXCEPTION_QUERY = """
query FailureEvidence($id: ID!, $cursor: String) {
  logsForRun(runId: $id, afterCursor: $cursor, limit: 100) {
    ... on EventConnection {
      cursor hasMore
      events {
        ... on ExecutionStepFailureEvent {
          stepKey
          error { className message cause { className message cause {
            className message cause { className message }
          } } }
        }
      }
    }
  }
}
"""


def _exception_evidence(run_id: str, known: list[str]) -> tuple[str, list[dict]]:
    if not known:
        return "no_recognized_failed_steps", []
    cursor = None
    evidence = {}
    try:
        for _ in range(5):
            page = query(EXCEPTION_QUERY, {"id": run_id, "cursor": cursor}, strict=True)["logsForRun"]
            for event in page["events"]:
                step = event.get("stepKey")
                if step in known and event.get("error"):
                    evidence[step] = {"failed_step": step, **classify_exception(event["error"])}
            if page["hasMore"] is False:
                status = "complete" if len(evidence) == len(known) else "missing_evidence"
                return status, list(evidence.values())
            if not page["cursor"] or page["cursor"] == cursor:
                break
            cursor = page["cursor"]
    except READ_ERRORS:
        return "unavailable", []
    return "incomplete_scan", []


def read_failure_details(run_id: str) -> dict:
    """Only report known UrbanPulse steps from a verified failed run."""
    if not isinstance(run_id, str):
        return {"error": "Expected a Dagster run UUID."}
    try:
        run_id = str(UUID(run_id))
    except ValueError:
        return {"error": "Expected a Dagster run UUID."}
    try:
        records = _failures({"runIds": [run_id]}, details=True)
        runs = recent_runs(records, details=True)
        if len(runs) != 1 or runs[0]["run_id"] != run_id or runs[0]["status"] != "FAILURE":
            return {"error": "No matching failed UrbanPulse run."}
        record = records[0]
        selected = sorted({"/".join(asset["path"]) for asset in record.get("assetSelection") or []} & ASSETS)
        failed = [step["stepKey"] for step in record["stepStats"] if step["status"] == "FAILURE"]
        known = sorted(set(failed) & ASSETS)
        hints = [GUIDANCE[name] for name in known if name in GUIDANCE]
        if not hints or len(failed) > len(hints):
            hints.append("Inspect the run events in Dagster before retrying.")
        scan, evidence = _exception_evidence(run_id, known)
        return {"run": runs[0], "selected_assets": selected, "failed_steps": known,
                "unrecognized_failed_steps": len(set(failed) - ASSETS),
                "exception_scan": scan, "diagnostics": evidence,
                "root_cause": "Unknown. Exception signatures indicate symptoms only.",
                "suggested_checks": hints}
    except READ_ERRORS:
        return {"error": "Dagster failure details unavailable. Check the GraphQL endpoint."}


def last_success(data, key):
    results = (data.get(key) or {}).get("results")
    return timestamp(results[0]["endTime"]) if results else None


def read_recent_runs(limit: int, job_name: str | None = None) -> dict:
    """Read one bounded history window, plus the latest successful incremental run."""
    if type(limit) is not int or not 1 <= limit <= 50:
        return {"error": "Choose an integer limit from 1 to 50."}
    if job_name is not None and (not isinstance(job_name, str) or job_name not in JOBS):
        return {"error": "Unknown UrbanPulse job.", "allowed_jobs": list(JOBS)}
    variables = {"limit": limit if job_name else 50,
                 "filter": {"pipelineName": job_name} if job_name else None}
    try:
        data = query(RECENT_QUERY, variables, strict=True)
        records = data["recent"]["results"]
        if not isinstance(records, list) or not isinstance(data["ingestion"]["results"], list):
            raise ValueError("Invalid run history")
        if job_name:
            records = [record for record in records if record["jobName"] == job_name]
        runs = recent_runs(records, details=True)[:limit]
        success = last_success(data, "ingestion")
    except READ_ERRORS:
        return {"error": "Dagster run history unavailable. Check the webserver and GraphQL endpoint."}
    return {
        "read_at_utc": datetime.now(UTC).isoformat(),
        "scope": job_name or "UrbanPulse runs among the latest 50 instance runs",
        "runs": runs,
        "latest_successful_incremental_end_utc": success.isoformat() if success else None,
        "note": "A successful incremental job may skip publication. Duration excludes queue time.",
    }


def publication(events):
    for event in events:
        status = next((item.get("text") for item in event["metadataEntries"]
                       if item["label"] == "status"), None)
        if status in {"published", "recovered"}:
            return timestamp(event["timestamp"], milliseconds=True), status
    return None, None


def load_health(*, strict=False):
    data = query(HEALTH_QUERY, strict=strict)
    records = (data.get("recent") or {}).get("results")
    materials = {}
    for node in data.get("assetNodes") or []:
        key = "/".join(node["assetKey"]["path"])
        events = node.get("assetMaterializations")
        if key in ASSETS and events:
            materials[key] = timestamp(events[0]["timestamp"], milliseconds=True)
    events = (data.get("bronze") or {}).get("assetMaterializations") or []
    published, action = publication(events)
    return {
        "read_at": datetime.now(UTC), "runs": recent_runs(records),
        "ingestion": last_success(data, "ingestion"), "analytics": last_success(data, "analytics"),
        "published": published, "action": action, "materials": materials,
    }


def read_asset_freshness(layer: str = "all") -> dict:
    """Compare observed processing times. Only published/recovered events count for Bronze."""
    if layer not in ("all", "bronze", "silver", "gold"):
        return {"error": "Choose all, bronze, silver or gold."}
    try:
        health = load_health(strict=True)
    except READ_ERRORS:
        return {"error": "Dagster freshness unavailable. Check the webserver and GraphQL endpoint."}
    now = health["read_at"]
    materials = health["materials"]
    silver = materials.get(SILVER)
    bronze = health["published"]

    def measure(when: datetime | None) -> dict:
        if when is None or when > now:
            return {"timestamp_utc": when.isoformat() if when else None, "age_hours": None,
                    "status": "future_timestamp" if when else "unavailable"}
        age = now - when
        return {"timestamp_utc": when.isoformat(), "age_hours": round(age.total_seconds() / 3600, 4),
                "status": "stale" if age > timedelta(hours=STALE_AFTER_HOURS) else "fresh"}

    def behind(when: datetime | None, upstream: datetime | None) -> bool | None:
        if when is None or upstream is None or max(when, upstream) > now:
            return None
        return when < upstream

    report = {
        "read_at_utc": now.isoformat(), "stale_after_hours": STALE_AFTER_HOURS,
        "note": "Processing times only. Timestamp order cannot prove missing records or source completeness.",
    }
    if layer in ("all", "bronze"):
        report["bronze"] = {
            "asset": BRONZE, "last_success_including_skips": measure(health["ingestion"]),
            "last_publication_or_recovery": measure(bronze), "action": health["action"],
            "scope": "Latest 25 incremental materializations. Daily backfills excluded.",
        }
    if layer in ("all", "silver"):
        report["silver"] = {"asset": SILVER, **measure(silver),
                            "predates_bronze_publication_or_recovery": behind(silver, bronze)}
    if layer in ("all", "gold"):
        report["gold"] = {
            "last_successful_analytics_job": measure(health["analytics"]),
            "models": {name: {**measure(materials.get(name)),
                              "predates_silver": behind(materials.get(name), silver)}
                       for name in GOLD},
        }
    return report
