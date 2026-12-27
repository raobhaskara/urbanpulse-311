"""Fixed recovery hints shared by the sensor and read-only diagnostics."""

import re

GUIDANCE = {
    "nyc311_source_profile": "Inspect source availability, schema and publication freshness.",
    "nyc311_bronze_requests": "Check the daily seal and pointer before recovering the original operation.",
    "nyc311_bronze_incremental": "Check pending.json and the SQLite ledger before retrying Bronze.",
    "nyc311_silver_requests_current": "Inspect conflicts and receipts before Silver-only recovery.",
}

# Match locally. Only these reviewed strings can leave the classifier.
RULES = (
    (r"set floor_utc or nyc311_incremental_floor_utc before the first scan",
     "CONFIGURATION_ERROR", "Missing initial incremental starting point.",
     "Check the starting date policy used by this run before retrying."),
    (r"select (exactly one |a )daily bronze partition|use a page size of 1 to 1000",
     "CONFIGURATION_ERROR", "Invalid daily Bronze configuration.",
     "Check the selected partition and page size."),
    (r"\bhttp 429\b|\b429 too many requests\b",
     "RATE_LIMIT", "The service reported HTTP 429.",
     "Check request frequency and the service retry interval."),
    (r"\b(?:socrata|httpx[.])\s*(?:read|connect|write|pool)?timeout(?:exception)?\b",
     "API_TIMEOUT", "An HTTP request timed out.",
     "Check service availability and request timeouts."),
    (r"could not set lock on file|conflicting lock is held|database is locked",
     "DATABASE_LOCK", "A database lock blocked access.",
     "Check for another writer before retrying."),
    (r"missing required column:",
     "SCHEMA_DRIFT", "A required column was missing.",
     "Compare the observed schema with the expected contract."),
    (r"\bsilverconflict\b|\basset check failed\b",
     "DATA_QUALITY", "A Silver conflict or failed asset check was reported.",
     "Review the failed validation or recorded Silver conflict."),
)


def classify_exception(error: dict) -> dict:
    """Inspect the deepest available cause first. Never echo provider text."""
    allowed = {"Failure", "SocrataError", "ContractError", "SilverConflict", "IOException",
               "OperationalError", "ReadTimeout", "ConnectTimeout", "DagsterExecutionStepExecutionError"}
    chain = []
    while isinstance(error, dict) and len(chain) < 4:
        chain.append(error)
        error = error.get("cause")
    for item in reversed(chain):
        name = item.get("className")
        text = str(item.get("message") or "")
        if name == "SilverConflict":
            text = "SilverConflict"
        for pattern, category, message, action in RULES:
            if re.search(pattern, text, re.I):
                return {"failure_category": category, "exception_type": name if name in allowed else "UNKNOWN",
                        "sanitized_message": message, "recommended_action": action}
    return {"failure_category": "UNKNOWN", "exception_type": "UNKNOWN",
            "sanitized_message": "No recognized exception signature.",
            "recommended_action": "Inspect the failed step in Dagster."}
