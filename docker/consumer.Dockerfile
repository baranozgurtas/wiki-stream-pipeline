# Consumer image: Redpanda -> Postgres.
# confluent-kafka bundles librdkafka; psycopg[binary] bundles libpq. No system
# build toolchain required.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app/src

WORKDIR /app

COPY requirements/common.txt requirements/consumer.txt ./requirements/
RUN pip install -r ./requirements/consumer.txt

COPY src/common ./src/common
COPY src/consumer ./src/consumer

RUN useradd --create-home --uid 10001 appuser
USER appuser

CMD ["python", "-m", "consumer"]
