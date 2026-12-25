"""Read an aggregate once, then filter in memory without holding a DuckDB lock."""

import os
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st


def gold_path() -> Path:
    setting = os.getenv("URBANPULSE_DATA_ROOT")
    root = Path(setting).expanduser() if setting else Path.home() / "urbanpulse_runtime" / "data"
    return root / "silver" / "nyc311.duckdb"


@st.cache_data(ttl=300, max_entries=4, show_spinner=False)
def load_gold(path: Path) -> tuple[pd.DataFrame, datetime]:
    # No user input enters SQL. Only grouped data leaves the connection.
    if not path.is_absolute() or not path.is_file():
        raise FileNotFoundError("Gold database unavailable")
    with duckdb.connect(str(path), read_only=True) as db:
        frame = db.execute("""
            SELECT request_date, coalesce(borough, 'UNKNOWN') AS borough,
                   coalesce(agency, 'UNKNOWN') AS agency,
                   coalesce(status, 'Unknown') AS status,
                   count(*) AS requests,
                   count(*) FILTER (WHERE is_closed) AS closed,
                   count(resolution_hours) AS measured,
                   sum(resolution_hours)::DOUBLE AS hours,
                   max(source_updated_at) AS latest_update
            FROM gold.fct_311_requests
            GROUP BY ALL
        """).to_arrow_table().to_pandas(date_as_object=False)
    return frame, datetime.now(UTC)


def agency_summary(rows: pd.DataFrame) -> pd.DataFrame:
    grouped = rows.groupby("agency")[["requests", "closed", "measured", "hours"]].sum()
    grouped["closure_rate"] = 100 * grouped.closed / grouped.requests
    grouped["average_hours"] = grouped.hours / grouped.measured.replace(0, float("nan"))
    return grouped.drop(columns="hours").sort_values("requests", ascending=False).reset_index()
