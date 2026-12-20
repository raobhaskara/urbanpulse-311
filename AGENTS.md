# UrbanPulse 311 - Engineering Instructions

## Project Objective
Build an independent, production-oriented
data engineering platform using NYC 311
public data.

## Technology Stack
- Python 3.12
- uv for dependency management
- Dagster OSS
- DuckDB and Parquet
- PostgreSQL in later phases
- dbt Core
- pytest
- GitHub Actions

## Development Approach
- Act as a senior data engineering mentor.
- Use the dagster-expert skill for Dagster tasks.
- Explain concepts and architectural decisions
  before implementation.
- Do not implement entire phases automatically.
- Request approval before major architectural
  changes.
- Prefer incremental, testable implementations.
- Explain generated code and relevant design
  trade-offs.

## Engineering Standards
- Use modern Dagster APIs.
- Use type hints and structured logging.
- Design for idempotency and recoverability.
- Include automated tests.
- Never hardcode credentials.
- Do not commit large datasets or database files.
- Document architectural decisions.
- Use environment variables for configuration.

## Learning Objectives
Cover assets, resources, IO managers,
partitions, backfills, jobs, schedules,
sensors, asset checks, retries, concurrency,
observability and deployment.

## Current Phase
Phase 0 - Project foundation.
Do not implement later phases without approval.
## Project Status Maintenance
After each significant implementation milestone, update
PROJECT_STATUS.md in the repository root in the same task.
Keep its 13 sections current for the external architecture mentor.
Verify the implementation, Git branch and HEAD, and record the date,
validation commands, outcomes, limitations and next steps.
Separate observed results from earlier checks and proposed work.
Only mark milestones complete when supported by evidence.
