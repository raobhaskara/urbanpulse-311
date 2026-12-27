# UrbanPulse 311 v1.0 acceptance

Use the [local AI setup](streamlit-dashboard.md#ai-assistant) with an existing
Gold database, the local Dagster webserver and no active DuckDB writer.
Run `uv run --locked --group ai streamlit run dashboard/app.py` at the repository root.
Open AI Assistant and enable **Show technical details** to confirm the provider.
Submitting to OpenAI incurs usage and shares recent context and tool evidence.
Use existing runs only. Keep triggers stopped and never manufacture a live failure.

## Release preparation · December 26, 2026

[CI on the base commit](https://github.com/raobhaskara/urbanpulse-311/actions/runs/52047975971) passed on `a7bbdcb` before the package version changed. Hosted CI for the release branch remains pending.

Local validation used a temporary copy of tracked files on Windows with Python 3.12.10 and isolated runtime directories. The locked install included the AI group and reported package version 1.0.0. Fresh dbt parsing and Dagster discovery passed. The offline suite passed 495 tests in 559.77 seconds with 34 Dagster beta and deprecation warnings. Compose validation and the Docker build passed. The Linux image loaded definitions with networking disabled.

All seven live scenarios below remain open. Offline fixtures cover follow-up queries, freshness, truncation and chat history. This run did not query NYC or a live model.

## Functional validation

Record the date and outcome of each check. Leave untested cases open.

- [ ] Ask “Which day had the most requests?” Compare the answer with the returned date and count. Confirm the loaded-data caveat.
- [ ] Ask “List all unique agency names.” Inspect the DISTINCT query and check for duplicates.
- [ ] Ask “Which borough led in December 2026?” then “What about November?” Confirm the year and changed month in SQL. Use two represented months if needed.
- [ ] Ask “Is my pipeline data fresh?” Compare Bronze publication, Silver and Gold times with Pipeline Health. A successful skip alone cannot prove publication.
- [ ] Ask “Which steps failed in the last seven days?” Compare run IDs and failed steps with Dagster. If no failures exist, record that diagnosis could not be exercised.
- [ ] Ask for all represented creation dates in order. With more than 1,000 dates, verify the warning. Compare with a separate count of dates in the daily mart.
- [ ] Toggle technical details and confirm no new tool execution. After eleven exchanges, only ten should remain. **New chat** clears them.

## Repeatable offline checks

Use disposable fixtures for SQL rejection, unavailable services, large results
and session limits. No provider credentials or NYC access are needed.

```powershell
uv sync --locked --group ai
uv run --offline --no-sync python -m pytest -q tests --tb=short --show-capture=no
docker compose config --quiet
docker build -t urbanpulse-311:acceptance .
docker run --rm --network none urbanpulse-311:acceptance
```

Dependency installation and image builds may download packages. The final
container checks Dagster definitions and exits. It does not validate ingestion
or call a model. The [Docker guide](docker-deployment.md) explains the AI limitation.
Record hosted CI separately against the pushed revision.
