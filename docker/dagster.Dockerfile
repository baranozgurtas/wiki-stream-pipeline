# Dagster image shared by the webserver and daemon services.
# Both run the same code location; their commands are supplied by docker-compose.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    DAGSTER_HOME=/opt/dagster/dagster_home \
    PYTHONPATH=/opt/dagster/app/src

WORKDIR /opt/dagster/app

# curl is used by the webserver container healthcheck.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements/dagster.txt ./requirements/dagster.txt
RUN pip install -r ./requirements/dagster.txt

# Dagster instance config (dagster.yaml) must live inside DAGSTER_HOME.
RUN mkdir -p "${DAGSTER_HOME}"
COPY config/ ./config/
COPY src/ ./src/
COPY config/dagster.yaml "${DAGSTER_HOME}/dagster.yaml"

# No CMD: docker-compose provides `dagster-webserver ...` or `dagster-daemon run ...`.
