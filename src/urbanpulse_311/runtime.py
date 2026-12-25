"""Runtime settings shared by the dashboard and manual backfill client."""

import os


def dagster_graphql_url() -> str:
    """Use the operator's endpoint or the existing local Dagster webserver."""
    return os.getenv("URBANPULSE_DAGSTER_GRAPHQL_URL", "").strip() or "http://127.0.0.1:3000/graphql"
