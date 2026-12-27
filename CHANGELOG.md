# Release notes

## 1.0.0 (unreleased)

UrbanPulse 311 brings NYC service requests from the public API into a local analytics dashboard. This first release covers historical loads, incremental updates, data quality checks and a read-only AI assistant.

### What users can do

- Backfill selected completed New York creation dates or poll Socrata for new and modified requests using a bounded UTC scan.
- Replay eligible Parquet observations into DuckDB, inspect processing receipts and investigate conflicting versions.
- Build five Gold models, review nine dbt tests and inspect five native Dagster checks.
- Explore demand and agency performance, compare processing timestamps and inspect quality results in Streamlit.
- Ask the optional Strands assistant about Gold data and Dagster operations using OpenAI or Ollama. Inspect SQL and sanitized tool evidence.

### Installation and operating limits

Start with the [README](README.md#quick-start). Fresh volumes are empty and automation starts stopped. Docker runs the core platform. Use the local AI group for the assistant. External model requests can cost money and send bounded evidence to the configured provider.

The assistant retains ten exchanges and uses excerpts from at most three earlier answers or clarifications. SQL previews show up to 1,000 rows. Large results send summary metadata to the model. Loaded data can be incomplete, and current status cannot substitute for historical status snapshots.

### Acceptance evidence

- The [Docker exercise](docs/docker-deployment.md#phase-94-live-demonstration) reconciled 15,248 distinct requests. A warning flagged seven early closures.
- The 1.0.0 offline suite passed all 495 tests with 34 Dagster warnings. Dagster loaded the definitions on Windows and in a network-disabled Linux container.
- [PR CI](https://github.com/raobhaskara/urbanpulse-311/actions/runs/51996751468) passed dependency installation, manifest generation, definition discovery, offline tests and Docker validation.

Before release, complete the [functional validation checklist](docs/v1-acceptance.md). See [deferred work](docs/deferred-features.md) for limitations and future options.
