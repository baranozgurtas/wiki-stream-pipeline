# Producer image: Wikipedia SSE -> Redpanda.
# confluent-kafka ships manylinux wheels that bundle librdkafka, so no system
# build toolchain or librdkafka-dev is required.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app/src

WORKDIR /app

COPY requirements/common.txt requirements/producer.txt ./requirements/
RUN pip install -r ./requirements/producer.txt

COPY src/common ./src/common
COPY src/producer ./src/producer

# Run as an unprivileged user.
RUN useradd --create-home --uid 10001 appuser
USER appuser

CMD ["python", "-m", "producer"]
