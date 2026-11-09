# Two images from one file:
#   app   - ingestion, serving API, dashboard (Python only)
#   flink - the PyFlink job (adds JDK 17 and the connector jars)
# No credentials are baked in: .env and the GCP key are excluded by .dockerignore
# and supplied at runtime by docker-compose.yml.

FROM python:3.12-slim-bookworm AS base
COPY --from=ghcr.io/astral-sh/uv:0.9.7 /uv /usr/local/bin/uv
WORKDIR /app
ENV UV_LINK_MODE=copy \
    UV_COMPILE_BYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH=/app/.venv/bin:$PATH

FROM base AS app
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project \
    --group bigtable --group bigquery --group serving
COPY . .
RUN uv sync --locked --no-dev --group bigtable --group bigquery --group serving

FROM base AS flink
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java
ENV JAVA_HOME=/opt/java
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project \
    --group flink --group bigtable --group bigquery
COPY scripts/fetch_flink_jars.sh scripts/
RUN bash scripts/fetch_flink_jars.sh
COPY . .
RUN uv sync --locked --no-dev --group flink --group bigtable --group bigquery
