"""Streamlit caching and quality checks for local Dagster monitoring."""

from datetime import UTC, datetime

import streamlit as st

from urbanpulse_311.dagster_monitoring import (
    BRONZE, GOLD, SILVER, load_health as read_health, query, timestamp,
)


@st.cache_data(ttl=30, show_spinner=False)
def load_health():
    return read_health()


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
