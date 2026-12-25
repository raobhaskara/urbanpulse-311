FROM python:3.12-slim-bookworm
COPY --from=ghcr.io/astral-sh/uv:0.13.17 /uv /usr/local/bin/uv

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_PYTHON_DOWNLOADS=never \
    UV_NO_CACHE=1 \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    URBANPULSE_DATA_ROOT=/runtime/data \
    DAGSTER_HOME=/runtime/dagster_home

RUN useradd --create-home --uid 10001 urbanpulse \
    && install -d -o urbanpulse -g urbanpulse /app "$URBANPULSE_DATA_ROOT" "$DAGSTER_HOME"
WORKDIR /app
USER urbanpulse

# The dev group supplies dg and the Dagster webserver.
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-install-project

COPY src/ src/
RUN uv sync --locked
ENV VIRTUAL_ENV=/app/.venv PATH="/app/.venv/bin:$PATH"

COPY --chown=urbanpulse:urbanpulse analytics/ analytics/
COPY dashboard/ dashboard/
COPY .streamlit/ .streamlit/
COPY config/ config/
COPY --chown=urbanpulse:urbanpulse config/dagster.yaml /runtime/dagster_home/dagster.yaml
COPY scripts/ scripts/

# The dbt assets require the manifest at import time. No database is built.
RUN dbt parse --project-dir analytics --profiles-dir analytics \
    && test -s analytics/target/manifest.json

# A standalone run validates discovery and exits without launching services.
CMD ["dg", "check", "defs"]
