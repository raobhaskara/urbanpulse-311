"""Discover the approved Gold schema without querying service request rows."""

import json
import os
from pathlib import Path

import duckdb
from strands import tool

REQUEST = "unique_key created_at closed_at agency agency_name complaint_type borough status incident_zip source_updated_at"
COUNTS = "total_requests currently_closed currently_not_closed unknown_status"

# Reviewed against analytics/models. Only these columns may be advertised.
MODELS = {
    "fct_311_requests": ("one current request", REQUEST + " request_date is_closed has_early_closure resolution_hours"),
    "stg_311_requests": ("one staged request", REQUEST),
    "mart_daily_requests": ("one creation date", "request_date " + COUNTS),
    "mart_borough_summary": ("one borough across loaded dates", "borough " + COUNTS),
    "mart_agency_performance": (
        "one agency across loaded dates",
        "agency total_requests currently_closed requests_with_resolution_time avg_resolution_hours",
    ),
}

MEANINGS = {
    "unique_key": "Text request identifier.",
    "created_at": "Request creation timestamp.",
    "closed_at": "Reported closure timestamp.",
    "agency": "Agency code.",
    "agency_name": "Full agency name.",
    "complaint_type": "Complaint category.",
    "borough": "Incident borough.",
    "status": "Request status at refresh.",
    "incident_zip": "Incident ZIP code as text.",
    "source_updated_at": "Source update time, separate from creation.",
    "request_date": "Creation date. Use for requests received in a period.",
    "is_closed": "True for Closed, null for unknown status.",
    "has_early_closure": "Closure predates creation.",
    "resolution_hours": "Hours to closure for closed requests with valid dates.",
    "total_requests": "Request count. Sum this across mart rows.",
    "currently_closed": "Requests marked Closed at refresh.",
    "currently_not_closed": "Known status other than Closed.",
    "unknown_status": "Requests with missing status.",
    "requests_with_resolution_time": "Count of valid resolution durations.",
    "avg_resolution_hours": "Mean valid resolution hours for the agency.",
}


def database_path() -> Path:
    setting = os.getenv("URBANPULSE_DATA_ROOT")
    root = Path(setting).expanduser() if setting else Path.home() / "urbanpulse_runtime" / "data"
    return root / "silver" / "nyc311.duckdb"


@tool
def get_gold_metadata() -> dict:
    """List approved DuckDB Gold tables, row meanings, column types and definitions."""
    path = database_path()
    if not path.is_absolute() or not path.is_file():
        return {"error": "Database unavailable. Check URBANPULSE_DATA_ROOT and the Silver build."}

    try:
        with duckdb.connect(str(path), read_only=True) as db:
            rows = db.execute("""
                SELECT table_name, column_name, data_type
                FROM information_schema.columns
                WHERE table_catalog = current_database() AND table_schema = 'gold'
                  AND table_name IN (SELECT unnest(?))
                ORDER BY table_name, ordinal_position
            """, [list(MODELS)]).fetchall()
    except duckdb.Error:
        return {"error": "Cannot read Gold metadata. Check for an active DuckDB writer and retry."}

    tables = {}
    used = set()
    for name, (grain, approved) in MODELS.items():
        allowed = set(approved.split())
        columns = {col: dtype for table, col, dtype in rows if table == name and col in allowed}
        if columns:
            tables[name] = {"grain": grain, "columns": columns}
            used.update(columns)
    if not tables:
        return {"error": "No approved Gold models found. Check the dbt analytics build."}
    return {
        "schema": "gold",
        "tables": tables,
        "definitions": {col: meaning for col, meaning in MEANINGS.items() if col in used},
        "coverage": "Loaded records only. Catalog metadata cannot establish complete date coverage.",
    }


if __name__ == "__main__":
    result = get_gold_metadata()
    if "error" in result:
        raise SystemExit(result["error"])
    print(json.dumps(result, indent=2))
