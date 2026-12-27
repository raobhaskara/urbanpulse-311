# UrbanPulse 311 architecture

[Quick start](../README.md#quick-start) · [Acceptance checks](v1-acceptance.md) · [Recovery procedures](incremental-ingestion-design.md)

## Follow one request

Suppose request `1001` opens on July 1 and closes in December. The July backfill stores the version it sees. An incremental scan can later capture the closure in a new observation. Silver matches the text key and accepts the newer version. After a Gold rebuild, July still has one request, now counted as currently closed. The dashboard cannot reconstruct how many requests were open on July 31 from current state alone.

## Data and control flow

```mermaid
flowchart TD
    API["NYC Open Data · erm2-nwe9"]
    subgraph Jobs["Dagster OSS"]
        Health["Source profile"]
        Day["Completed New York day"]
        Inc["UTC update window"]
        Apply["Apply eligible observations"]
        Build["dbt build"]
        Checks["Native checks"]
    end
    API -->|Metadata and sample| Health
    API -->|created_date| Day
    API -->|:updated_at| Inc
    Inc <-->|Plan and verified commit| Ledger[("SQLite ingestion ledger")]
    Day --> Daily["Daily Parquet and manifest"]
    Inc --> Change["Incremental Parquet and manifest"]
    Daily -->|Promoted version| Apply
    Change -->|Committed generation| Apply
    Ledger -->|Eligibility| Apply
    subgraph Database["One DuckDB file"]
        Silver["Silver current rows and receipts"]
        Gold["Gold view, fact and marts"]
    end
    Apply -->|Transaction| Silver
    Silver --> Build --> Gold
    Change --> Checks
    Silver --> Checks
    Checks --> Events["Dagster instance events"]
    Build -->|dbt test results| Events
    Events -->|GraphQL| UI["Streamlit"]
    Gold -->|Read-only queries| UI
```

Arrows show data or evidence flow. [Job selections](../src/urbanpulse_311/jobs.py) determine which steps run together. Daily Bronze can finish without Silver. The incremental job selects both. Gold refresh and native quality checks have their own jobs. Schedules and sensors start stopped on fresh instances.

### Two ways into Bronze

| Decision | [Daily extraction](../src/urbanpulse_311/extraction/nyc311.py) | [Incremental extraction](../src/urbanpulse_311/extraction/incremental.py) |
| --- | --- | --- |
| Use case | Rebuild one creation day or backfill a range | Discover inserted and modified records |
| Window | Creation date from local midnight inclusive to next midnight exclusive | UTC lower bound inclusive, fixed scan end exclusive |
| Page order | `created_date, unique_key` | `:updated_at, unique_key` |
| Restart state | Dagster partition and promoted observation | SQLite checkpoint and pending publication intent |

After each page, the next page starts strictly after its last timestamp and key. This handles timestamp ties. The next incremental **run** starts one hour before the saved watermark, bounded by its initial floor. The watermark tracks the largest accepted source update timestamp. Empty scans leave it unchanged.

API polling can miss changes outside the overlap, intermediate edits and deletions. A fixed upper bound does not create a source snapshot. Processing freshness only describes when the pipeline ran. See [source evidence](source-analysis.md).

### Where recovery starts

| Interruption | Evidence and response |
| --- | --- |
| Extraction stops before publication | Incomplete staging files are ineligible. Retry the affected window. |
| Parquet published before SQLite commit | Inspect pending intent, manifest and ledger. The [publisher](../src/urbanpulse_311/storage/incremental.py) verifies the observation before completing the commit. Never advance the timestamp by hand. |
| Bronze committed, Silver failed | Run `nyc311_silver_recovery_job`. The [Silver writer](../src/urbanpulse_311/storage/silver.py) uses observation identity and digest to recognize completed work. Rows and receipt commit together. |
| Same key and timestamp, different business hash | Roll back the affected observation. Inspect conflict evidence and both source versions before retrying. Older data cannot overwrite newer state. |
| Silver succeeded, Gold failed | Rerun `nyc311_analytics_job` after resolving the failure. Inspect dbt test results. |

Dagster tracks executions separately from the ingestion ledger. A successful run may skip publication. A sensor cursor is not proof of a Silver transaction. The local design uses writer controls to serialize conflicting jobs. Close external writers and avoid running manual dbt builds during Silver updates.

## Analytical contract

`silver_311_current` → `gold.stg_311_requests` → [`gold.fct_311_requests`](../analytics/models/intermediate/fct_311_requests.sql) → daily, borough and agency marts.

The fact grain is one current request. Count fact rows or sum `total_requests` in the daily mart. Counting daily rows counts represented dates. The agency average excludes missing and negative durations and requires Closed status. Inspect the valid-duration count alongside the mean. [Model guide](dbt-analytics.md)

## Agent execution

```mermaid
sequenceDiagram
    actor User
    participant UI as Streamlit
    participant Agent as Strands
    participant Model as OpenAI or Ollama
    participant Tools as Python tools
    participant Data as Dagster or DuckDB
    User->>UI: Submit a question
    UI->>Agent: Question and bounded context
    loop Up to six sequential tool calls
        Agent->>Model: Available tools and evidence
        Model-->>Agent: Requested tool and arguments
        Agent->>Tools: Validate call and enforce order
        Tools->>Data: Read approved evidence
        Data-->>Tools: Rows or events
        Tools-->>Agent: Bounded result or sanitized diagnostics
    end
    Agent->>Model: Request evidence-based answer
    Model-->>Agent: Structured reply
    Agent-->>UI: Answer, local results and activity
    UI-->>User: Show details on demand
```

- **Business question** — `get_gold_metadata` precedes one `execute_gold_sql`. Python validates the SQL syntax tree and rebuilds the allowed query with bound filters. The local preview holds up to 1,000 rows. Above 100 rows or 12,000 serialized characters the model receives summary metadata.
- **Monitoring** — `get_recent_runs` describes job outcomes. `get_asset_freshness` distinguishes successful runs from actual publication and refresh times.
- **Investigation** — `get_failed_runs` identifies a run. `get_run_failure_details` verifies the run and returns sanitized diagnostic evidence. Exception signatures indicate symptoms. The assistant has no retry or write tool.

This diagram shows a successful tool-assisted exchange. The [agent](../src/urbanpulse_311/agent/analytics.py) can also request clarification or report unavailable evidence. Streamlit retains ten exchanges and passes excerpts from at most three prior answers or clarifications. Review [provider settings](ai-reliability-agent.md) before sharing operational metadata.
