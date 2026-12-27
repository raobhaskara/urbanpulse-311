# Docker and GitHub Actions CI

## Version 1.0 AI limitation

The existing image installs the core and development dependencies. The AI Assistant
page shows setup instructions because the optional AI group is absent. For the
interview demo, run the [assistant locally](streamlit-dashboard.md#ai-assistant)
with the Windows runtime and local Dagster webserver. Compose uses separate
volumes, so its data and run history can differ. Never copy a provider key into the image.

CI installs the locked AI group on the test runner, checks provider imports and
runs offline tests with mocked providers. The image build stays independent.
See the [acceptance checklist](v1-acceptance.md) for the smoke test scope.

## Phase 9.1 runtime configuration

Windows users can keep the existing PowerShell launcher and dashboard commands. No Docker service is needed for these settings.

| Process setting | Local default | Compose value |
| --- | --- | --- |
| `URBANPULSE_DATA_ROOT` | `urbanpulse_runtime/data` under the user home directory | `/runtime/data` |
| `DAGSTER_HOME` | Windows launcher uses `$HOME/urbanpulse_runtime/dagster_home` | `/runtime/dagster_home` |
| `URBANPULSE_DAGSTER_GRAPHQL_URL` | `http://127.0.0.1:3000/graphql` | `http://dagster:3000/graphql` in Streamlit |

Use an absolute data root. The dbt profile uses that value first, then falls back to the home directory from `USERPROFILE` or `HOME`. Silver, Gold and Streamlit share `silver/nyc311.duckdb` under the root.

Set overrides in the process environment before launching clients. The dashboard reads GraphQL. The manual backfill utility can submit work to the same endpoint with explicit launch options. Use only a trusted endpoint. Leave it unset on Windows for the existing local server.

## Build and check the image (Phase 9.2)

Start Docker Desktop in Linux container mode. From the repository root in PowerShell run

```powershell
docker build --progress=plain --tag urbanpulse-311:phase9 .
docker image inspect urbanpulse-311:phase9 --format '{{.Os}}/{{.Architecture}} {{.Config.User}} {{.Size}}'
docker run --rm --network none urbanpulse-311:phase9
```

The dot selects the repository as the build context. The allowlist in `.dockerignore` excludes host runtime data, credentials, the Windows virtual environment and generated dbt artifacts. Add new required input paths to the allowlist when extending the project.

The image uses Python 3.12 and a pinned uv binary. Docker can reuse the dependency layer when only project code changes. The locked development group includes the Dagster CLI and webserver. The second sync installs the project from source so the existing dbt asset can locate `/app/analytics`. Parsing creates a fresh manifest in the image. Rebuild after changing code, models, dependencies or configuration.

The final command runs `dg check defs` as an unprivileged user without networking, published ports or host mounts. It exits after validation and removes the temporary container. The image stays available locally. No ingestion is launched.

## Start both services

Use Docker Desktop in Linux container mode. Use an updated Engine (28 or later) for [localhost port isolation](https://docs.docker.com/engine/network/port-publishing/). From the repository root in PowerShell, build once on a new checkout or after source changes.

```powershell
docker compose config --quiet
docker compose build dagster
docker compose up -d --wait --wait-timeout 150
docker compose ps
```

Both services use the same local image. Open [Docker Dagster](http://127.0.0.1:3001) and [Docker Streamlit](http://127.0.0.1:8502). The separate host ports leave Windows ports 3000 and 8501 available. Inside Compose, Streamlit uses the service name `dagster` on port 3000. Both servers listen on their container interfaces. Docker publishes them only on host loopback.

Dagster initializes the pools before starting the webserver and daemon. Fresh schedules and sensors start stopped. Existing trigger state survives restarts. Startup does not launch ingestion. Gold metrics are unavailable until you populate Silver and build Gold. Health checks test HTTP availability only. If the dashboard opens before Dagster is ready, select **Refresh**.

## First run with empty volumes

The image includes application code and a parsed dbt manifest. Data and run history live in Docker volumes on the machine that created them. To populate an empty instance, use **Jobs** in Docker Dagster on port 3001. These manual steps contact NYC Open Data. Check the target instance and wait for each job to succeed before continuing.

1. Run `nyc311_source_health_job` and inspect the source profile.
2. Run `nyc311_historical_job` for one completed New York creation date, then `nyc311_silver_recovery_job`. The historical job writes Bronze only.
3. For incremental validation, set a recent UTC `floor_utc` in the [first-run configuration](#phase-94-live-demonstration). Choose a short window that includes a known publication. Reusing the old sample timestamp later can request substantially more data. The default initial window is 14 days. The incremental job also applies Silver changes.
4. Run `nyc311_analytics_job` to build Gold, followed by `nyc311_quality_job` for native checks. Inspect individual check results even if the jobs succeeded. Refresh Streamlit on port 8502.

For a daily-only preview, skip step 3. The incremental Bronze check needs an incremental observation. The Windows backfill CLI defaults to port 3000. A host client targeting Docker must use `http://127.0.0.1:3001/graphql`.

## Logs, shutdown and persistence

```powershell
docker compose logs --tail 50 dagster
docker compose logs -f streamlit
docker compose stop
docker compose start
docker compose down
```

Use these commands individually. Ctrl+C exits log following. Stop and start reuse the containers. Down removes the containers and project network. Use the startup command again to recreate them. Wait for any running jobs to finish before stopping or rebuilding.

| Named volume | Contents | Access |
| --- | --- | --- |
| `urbanpulse311_data` | Bronze Parquet, SQLite checkpoints and Silver/Gold DuckDB | Dagster writes, Streamlit reads |
| `urbanpulse311_dagster_home` | Dagster instance configuration, run history and events | Dagster only |

Inspect with `docker volume ls`. Both volumes survive ordinary shutdown and rebuilds. Avoid `down -v` because it deletes the volumes. Existing instance configuration persists when the image changes. No Windows runtime folder is mounted. If a writer holds DuckDB, wait for completion and refresh the dashboard.

## Phase 9.4 live demonstration

On the original demonstration machine, open [Docker Dagster](http://127.0.0.1:3001) and select **Runs** to inspect the six successful jobs from December 25, 2026. Those volumes survived container recreation. Other machines and later runs will have different results.

| Job | Observed result |
| --- | --- |
| `nyc311_source_health_job` | Source profile succeeded |
| `nyc311_historical_job` | December 11, 2026 creation partition, 11,212 rows |
| `nyc311_silver_recovery_job` | 11,212 distinct keys and one receipt |
| `nyc311_incremental_job` | 4,036 inserts, bringing Silver to 15,248 distinct keys and two receipts |
| `nyc311_analytics_job` | Five Gold models and nine passing dbt tests |
| `nyc311_quality_job` | Four native checks passed and one warned |

The first incremental run used this config after a bounded count of the latest updates.

```yaml
ops:
  nyc311_bronze_incremental:
    config:
      floor_utc: "2026-12-25T02:50:00Z"
```

The Docker checkpoint stores that floor and a first watermark of `2026-12-25T02:51:00.970Z`. Leave the floor unset on subsequent runs. The sample contains one complete creation partition and a slice of changes spanning other creation dates. It does not demonstrate updates to existing Silver keys or full historical coverage.

Open [Docker Streamlit](http://127.0.0.1:8502) and refresh each page. Compare the Business Analytics total with the fact table, inspect six successful runs in Pipeline Health, then filter Data Quality to **Warning**. Inspect `silver_valid_closure_dates` for seven early closures. The check preserves the source values. Dashboard refresh reads existing results without launching jobs.

## GitHub Actions CI

[UrbanPulse CI](../.github/workflows/ci.yml) runs on branch pushes and pull requests targeting `main`. A branch with an open pull request can produce both runs. The single `validate` job uses a temporary Ubuntu runner with read-only repository permission and a 30-minute timeout.

1. Check out the code, install uv and Python 3.12, then run `uv sync --locked`. A stale lockfile fails the job.
2. Create disposable data and Dagster directories under the runner's temporary directory. Copy the repository instance configuration.
3. Parse dbt and check the manifest exists before Dagster imports the Gold assets. Parsing does not execute models or query Silver.
4. Run `dg check defs` and the offline pytest suite with existing dependencies. The tests use temporary databases and mocked API responses.
5. Validate Compose, build the Linux image and run its default definition check with Docker networking disabled.

The runner downloads actions, packages and base images. It needs no NYC credentials, production data or cloud account. CI publishes no image and starts no long-running services.

After a push, open **Actions → UrbanPulse CI**, choose the commit and open **validate**. Expand the first failing step to see its command and output. A local Docker test cannot confirm hosted runner behavior.
