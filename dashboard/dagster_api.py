"""Read-only local Dagster GraphQL queries for the dashboard."""

from datetime import UTC, datetime

import httpx
import streamlit as st

from urbanpulse_311.runtime import dagster_graphql_url

GOLD = ("stg_311_requests", "fct_311_requests", "mart_daily_requests",
        "mart_borough_summary", "mart_agency_performance")
SILVER = "nyc311_silver_requests_current"
BRONZE = "nyc311_bronze_incremental"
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


QUALITY_QUERY = """
query Quality {
  assetNodes {
    assetKey { path }
    assetChecksOrError {
      ... on AssetChecks {
        checks {
          name
          executionForLatestMaterialization {
            status
            evaluation {
              success severity timestamp
              metadataEntries {
                label
                ... on TextMetadataEntry { text }
                ... on IntMetadataEntry { intValue }
              }
            }
          }
        }
      }
    }
  }
}
"""


def query(document: str) -> dict:
    with httpx.Client(timeout=6, trust_env=False) as client:
        response = client.post(dagster_graphql_url(), json={"query": document})
        response.raise_for_status()
        payload = response.json()
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), dict):
        raise ValueError("Dagster response unavailable")
    return payload["data"]


def timestamp(value, *, milliseconds=False):
    if value is None:
        return None
    return datetime.fromtimestamp(float(value) / (1000 if milliseconds else 1), UTC)


def recent_runs(records):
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
        runs.append({"Job": job, "Status": record["status"],
                     "Submitted (UTC)": timestamp(record["creationTime"]),
                     "Duration (s)": elapsed})
    return runs


def last_success(data, key):
    results = (data.get(key) or {}).get("results")
    return timestamp(results[0]["endTime"]) if results else None


def publication(events):
    for event in events:
        status = next((item.get("text") for item in event["metadataEntries"]
                       if item["label"] == "status"), None)
        if status in {"published", "recovered"}:
            return timestamp(event["timestamp"], milliseconds=True), status
    return None, None


@st.cache_data(ttl=30, show_spinner=False)
def load_health():
    data = query(HEALTH_QUERY)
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


def check_result(execution):
    """Only a completed evaluation can establish a pass or a quality violation."""
    if execution is None:
        return "Not evaluated"
    evaluation = execution.get("evaluation")
    if not evaluation:
        return "Unavailable"
    if evaluation.get("success") is True:
        return "Passed"
    if evaluation.get("success") is False:
        return {"WARN": "Warning", "ERROR": "Failed"}.get(evaluation.get("severity"), "Unavailable")
    return "Unavailable"


@st.cache_data(ttl=60, show_spinner=False)
def load_quality():
    nodes = query(QUALITY_QUERY)["assetNodes"]
    checks = []
    seen = set()
    for node in nodes:
        asset = "/".join(node["assetKey"]["path"])
        if asset not in {BRONZE, SILVER, *GOLD}:
            continue
        seen.add(asset)
        for check in node["assetChecksOrError"]["checks"]:
            execution = check["executionForLatestMaterialization"]
            evaluation = (execution or {}).get("evaluation") or {}
            details = {}
            for entry in evaluation.get("metadataEntries") or []:
                label = entry["label"]
                if label in {"validation_sql", "investigation_sql", "sql_scope"} and entry.get("text"):
                    details[label] = entry["text"]
                if label in {"expected_rows", "actual_rows", "early_closures", "missing_receipts",
                             "duplicate_keys", "rows_with_nulls"} and entry.get("intValue") is not None:
                    details[label] = entry["intValue"]
            when = timestamp(evaluation.get("timestamp"))
            checks.append({
                "Check": check["name"], "Asset": asset,
                "Type": "dbt" if asset in GOLD else "Native Dagster",
                "Result": check_result(execution),
                "Severity": evaluation.get("severity") or "—",
                "Evaluated (UTC)": when.strftime("%Y-%m-%d %H:%M:%S") if when else "—",
                "details": details,
            })
    if not checks or seen != {BRONZE, SILVER, *GOLD}:
        raise ValueError("Incomplete check inventory")
    return checks, datetime.now(UTC)
