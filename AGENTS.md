# UrbanPulse 311 - Engineering Instructions

## Project Objective
Build an independent, production-oriented
data engineering platform using NYC 311
public data.

## Technology Stack
- Python 3.12
- uv for dependency management
- Dagster OSS
- HTTPX for bounded Socrata reads
- PyArrow for the in-memory Bronze contract
- pytest for offline resource, contract and asset tests

Planned technologies

- DuckDB and Parquet
- PostgreSQL in later phases
- dbt Core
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
Phase 2B.6 - Final Bronze review and offline validation.
The December 11, 2026 live trial and rerun are complete. Keep further trials subject to approval.
Select both assets together for Bronze. Require the profile materialization
in the same run. Hold the daily reservation through IO manager teardown.
Use temporary storage for tests. Preserve atomic replacement and daily locking.
Require an explicit source date on read. Use mocked HTTP and temporary files until live approval.
Preserve original timestamp strings and text identifiers. Use half-open
source date windows. Keep the 44-field baseline distinct from the projection.
Retain retry and drift diagnostics and share one deadline per extraction.
Keep both bounds on every count and page. Never publish partial results.
Keep future runtime files outside Git and OneDrive.
Keep API reads bounded. Never issue full-table counts during profiling.
Use synthetic fixtures and mock the HTTP transport in tests.
The resource owns HTTP retries. Avoid multiplying attempts in Dagster.
Keep definition loading offline. The Socrata profile component registers
two assets and two resources through defs/nyc311_source/defs.yaml.
Update the registry smoke test when adding definitions intentionally.
Treat publication freshness as a point-in-time measurement, separate
from request completeness. The approved one-row probe is complete. Further live extraction and publication require approval.
Do not implement later phases without approval.

## GitHub Flow

- Keep `main` stable. Start a short-lived branch from an up-to-date
  `main` for each logical change. Address review feedback on that branch.
- Use lowercase, hyphenated names with a prefix such as `feature/`,
  `fix/`, `docs/`, `refactor/`, `test/` or `chore/`.
- Route changes to `main` through a reviewed pull request. Do not commit
  or push directly to `main`.

## Conventional Commits

Use `type(scope): description` with an optional scope and a concise,
imperative subject. Choose `feat`, `fix`, `docs`, `test`, `refactor`,
`chore`, `ci` or `perf` according to the change. For example,
`docs: explain local Dagster startup`.

## Pull requests and approvals

- Review the full branch diff against the target branch. Check for
  credentials, generated files, runtime data and breaking changes.
  Run applicable validation and tests. Report failures and skipped checks.
- Include the summary, motivation, changes, architecture decisions,
  validation results, risks, limitations, documentation updates and
  follow-up tasks in the pull request. Mark inapplicable items explicitly.
- Resolve review feedback and check required reviews and checks before merging.
- Codex must obtain explicit user approval for each action involving
  staging, committing, pushing, opening a pull request, merging or
  deleting a branch. Approval covers only the actions named. A commit
  approval does not authorize a push. A push or favorable review does
  not authorize a merge.
- Require separate explicit approval for force pushes or rewriting
  shared history.

## Project Status Maintenance
After each significant implementation milestone, update
PROJECT_STATUS.md and the current phase in AGENTS.md in the same task.
Keep its 13 sections current for the external architecture mentor.
Verify the implementation, Git branch and HEAD, and record the date,
validation commands, outcomes, limitations and next steps.
Separate observed results from earlier checks and proposed work.
Only mark milestones complete when supported by evidence.
