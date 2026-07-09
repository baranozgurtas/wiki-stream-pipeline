# Real-Time Wikipedia Stream Pipeline

![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=flat-square&logo=python&logoColor=white)
![Redpanda](https://img.shields.io/badge/Redpanda-Kafka%20API-E14226?style=flat-square&logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![Dagster](https://img.shields.io/badge/Dagster-orchestration-654FF0?style=flat-square&logo=dagster&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)
![pytest](https://img.shields.io/badge/tested%20with-pytest-0A9EDC?style=flat-square&logo=pytest&logoColor=white)

A real-time streaming data pipeline built for production hygiene rather than for a
large tool count. It ingests the live Wikipedia recent-changes feed, moves it through
Redpanda (Kafka-compatible), lands it idempotently in Postgres, and runs scheduled
data-quality checks and rollups in Dagster. The whole stack comes up with one
`docker compose up`.

The design target is a strong mid-level data engineer: correctness, reliability, and
operational maturity done well, without reaching for heavy distributed systems. There
is deliberately no Flink, Spark, Iceberg, or Trino here. The interesting parts are the
delivery semantics, the idempotent sink, the two-tier dead-letter queue, the failure
taxonomy, and the data-quality layer, not the size of the stack.

## What it does

- Streams the Wikipedia EventStreams `recentchange` SSE feed (real, free, always on).
- Validates every event at ingest and routes malformed events to a dead-letter queue.
- Publishes validated events to Redpanda, keyed by wiki domain.
- Consumes them with a consumer group and lands them in Postgres with an idempotent
  upsert, so replays and redelivery never create duplicate rows.
- Dead-letters valid-but-unprocessable events separately, after retries.
- Runs Dagster on a schedule to compute per-minute rollups, run data-quality checks
  (including a stalled-consumer freshness alarm), and load dead letters into a
  queryable table.

## Architecture

```
                     Wikipedia EventStreams
                  (SSE: recentchange, no auth)
                              |
                              v
                 +-------------------------+
                 |        PRODUCER         |   always-on service
                 |  SSE -> parse_event()   |
                 |  validation gate        |
                 +-----------+-------------+
                    valid     |     invalid / malformed
                              |            |
                              v            v (producer-stage)
                    [ recent-changes ]  [ recent-changes.dlq ]
                       3 partitions        1 partition
                       key = domain           ^
                              |               |
                              v               | (consumer-stage,
                 +-------------------------+   |  after N retries)
                 |        CONSUMER         |   |
                 |  consumer group         |---+
                 |  manual offset commit   |
                 |  idempotent upsert      |
                 +-----------+-------------+
                             | INSERT ... ON CONFLICT (event_id) DO NOTHING
                             v
                 +-------------------------+
                 |        POSTGRES         |
                 |  recent_changes         |<-------------------+
                 |  domain_activity_1m     |                    |
                 |  domain_bot_ratio_1m    |   reads landed     |
                 |  dead_letter_events     |   data only        |
                 +-------------------------+                    |
                             ^                                  |
                             | loads DLQ topic                  |
                             |                                  |
                 +-------------------------+                    |
                 |         DAGSTER         |   scheduled batch  |
                 |  rollups + DQ checks    |--------------------+
                 |  DLQ -> table loader    |
                 |  (never runs the stream)|
                 +-------------------------+

  Observability: Redpanda Console (topics, groups, DLQ) and the Dagster UI.
```

The streaming producer and consumer are long-running services. Dagster only reads
what has already landed and writes the rollup and dead-letter tables. It never runs
the producer or consumer.

## Tech stack

| Layer            | Choice                        | Why                                            |
|------------------|-------------------------------|------------------------------------------------|
| Source           | Wikipedia EventStreams (SSE)  | Real, free, no auth, continuous                 |
| Streaming broker | Redpanda (Kafka API)          | Single lightweight service, Kafka-compatible    |
| Stream processing| Plain Python (confluent-kafka)| Every line is defensible; no Flink/Spark        |
| Sink / warehouse | PostgreSQL 16                 | Idempotent upserts, generated columns, JSONB    |
| Orchestration    | Dagster (asset-based)         | Scheduled batch checks and rollups              |
| Packaging        | Docker Compose                | One-command multi-service stack                 |
| Validation       | Pydantic + Pandera            | Schema gate on ingest, row-level DQ checks      |
| Tests            | pytest                        | Pure suite offline, DB suite gated by a fixture |

## Repository layout

```
wiki-stream-pipeline/
├── docker-compose.yml          # redpanda, console, topic-init, producer, consumer, postgres, dagster
├── Makefile                    # up / down / create-topics / schema / psql / logs / ...
├── pytest.ini                  # pythonpath=src, db marker
├── config/                     # dagster.yaml, workspace.yaml, console config
├── docker/                     # producer / consumer / dagster Dockerfiles
├── postgres/init/              # 00 create dagster db, 01 application schema
├── requirements/               # common, producer, consumer, dagster, dev
├── src/
│   ├── common/                 # schema (contract), config, dlq envelope, kafka producer, logging
│   ├── producer/               # sse client, validation gate, main
│   ├── consumer/               # sink, processor, main (the correctness crux)
│   └── dagster_pipeline/       # assets, checks, sql, quality, resources, definitions
└── tests/                      # pure suite + db-gated suite
```

## How to run

Prerequisites: Docker with the Compose plugin. `make` is optional; every target maps
to a plain `docker compose` command.

### Bring up the stack

```bash
cp .env.example .env
make up
```

`make up` builds the images and starts every service. Two things provision
automatically on first start:

- Topics are created by the one-shot `topic-init` service with the intended
  partition counts (`recent-changes` with 3 partitions, `recent-changes.dlq` with 1).
- The application schema is applied by Postgres on first initialization from
  `postgres/init/01-schema.sql`.

The following commands are therefore only needed for manual re-provisioning, for
example after changing partition counts or re-applying the schema without wiping the
data volume:

```bash
make create-topics    # (re)create the topics with the right partition counts
make schema           # (re)apply the application schema to the running Postgres
make ps               # confirm services are healthy
```

### See data flowing

- Redpanda Console: http://localhost:8080  (topics, messages, consumer groups, and
  the DLQ topic).
- Dagster UI: http://localhost:3000  (assets, the data-quality checks, the
  `batch_rollups_every_minute` schedule, and run history).
- Postgres directly:

```bash
make psql
```

```sql
SELECT count(*) FROM recent_changes;

SELECT domain, change_count, byte_delta_abs_sum
FROM domain_activity_1m
ORDER BY minute_bucket DESC, change_count DESC
LIMIT 10;

SELECT domain, total_count, bot_count, bot_ratio
FROM domain_bot_ratio_1m
ORDER BY minute_bucket DESC
LIMIT 10;

SELECT stage, reason, count(*)
FROM dead_letter_events
GROUP BY stage, reason;
```

### Tear down

```bash
make down     # stop, keep data
make clean    # stop and delete volumes (destroys data)
```

## Live run

The screenshots below are from a real run against the live Wikipedia stream.

**Consumer group tracking offsets and lag across the three partitions.** The consumer
keeps pace with the producer, so lag stays low (single digits per partition) while the
stream flows in real time.

![Consumer group lag](docs/consumer-lag.png)

**Dagster asset catalog.** The three batch assets materialize from the landed data,
while `recent_changes` stays external (it is written by the always-on consumer, not by
Dagster).

![Dagster assets](docs/dagster-assets.png)

**Redpanda cluster overview.**

![Redpanda overview](docs/kafka-overview.png)

**Landed and aggregated data in Postgres.** A representative `domain_activity_1m`
window, ordered by change count. High-traffic wikis such as `commons.wikimedia.org`
dominate the volume, which is the domain skew described under Design decisions:

```
        domain         | change_count | byte_delta_abs_sum
-----------------------+--------------+--------------------
 commons.wikimedia.org |         2103 |            2337368
 commons.wikimedia.org |         1474 |            3082877
 commons.wikimedia.org |         1380 |            1815159
 commons.wikimedia.org |          983 |            1751620
 commons.wikimedia.org |          952 |            1981958
```

The generated `bot_ratio` column is computed by Postgres from the stored counts, so it
can never drift from `total_count` and `bot_count`:

```
        domain         | total_count | bot_count | bot_ratio
-----------------------+-------------+-----------+-----------
 commons.wikimedia.org |        2103 |       301 |    0.1431
 commons.wikimedia.org |        1474 |       179 |    0.1214
 commons.wikimedia.org |         983 |       353 |    0.3591
```

Idempotency holds end to end: `SELECT count(*), count(DISTINCT event_id) FROM
recent_changes` returns equal values, so at-least-once redelivery never produces a
duplicate row.

## Running the tests

The pure suite runs offline with no database. The database-touching tests are gated
behind a fixture and only run when `TEST_DATABASE_URL` is set.

```bash
pip install -r requirements/dev.txt

# Pure suite only (no database): database tests are skipped automatically.
pytest
# -> 37 passed, 9 skipped

# Full suite against a throwaway database.
export TEST_DATABASE_URL="postgresql://wikistream:wikistream@localhost:5432/wikistream"
pytest
# -> 46 passed

# Deselect the database tests explicitly.
pytest -m "not db"
```

Note: the database tests truncate the application tables between tests. Point
`TEST_DATABASE_URL` at a scratch database, not at anything whose contents you want to
keep. If you point it at the running compose Postgres, run it against a fresh stack.

## Delivery semantics

This pipeline is at-least-once in transport, made effectively-once at rest by an
idempotent sink. That is an honest description: true exactly-once to an external
database is not achievable with Kafka transactions alone, so the design does not claim
it.

### Where duplicates can arise

1. Producer to Kafka. With `acks=all` and retries, a produce can be acknowledged by
   the broker while the acknowledgement is lost, so the producer retries and writes a
   duplicate. `enable.idempotence=true` removes this within a producer session.
2. SSE reconnect. On reconnect the producer resumes with `Last-Event-ID`, which is
   approximate at the boundary, so a few events near the reconnection point can be
   re-read and re-produced.
3. Consumer to Postgres. The consumer writes a batch, then commits offsets. A crash
   between those two steps means the batch is re-read on restart.

### The idempotency key

Every event carries `meta.id`, a UUID minted by EventStreams that stays the same when
the same logical event is redelivered. That value becomes `recent_changes.event_id`,
the primary key. The sink upserts with `INSERT ... ON CONFLICT (event_id) DO NOTHING`.
Because recent-changes events are immutable, `DO NOTHING` is correct: a duplicate
carries identical data, so there is no lost update. Any duplicate from any of the
three sources above collapses to a single row.

### Offset-commit ordering (the correctness crux)

The consumer uses a consumer group with `enable.auto.commit=false` and
`enable.auto.offset.store=false`, so librdkafka never advances offsets on its own. Per
batch the order is fixed and never reordered:

1. Read up to N messages.
2. Write the good records to Postgres in a single transaction and commit it.
3. Flush the dead-letter producer so every dead letter for the batch is durable.
4. Only then commit the batch offsets, computed as `max(offset) + 1` per partition.

Committing the offset strictly after the write is durable is what makes the pipeline
lose nothing. If the process crashes between the write and the commit, the whole batch
is re-read on restart, the upserts no-op on the primary key, and re-produced dead
letters are deduplicated downstream by their dedup key. The same property makes
rebalances safe: a partition revoked mid-batch was never committed, so its new owner
re-reads and idempotency absorbs the overlap.

### Documented upgrade path (not built)

The next step toward effectively-once even without relying on idempotency is
transactional offset tracking: store the Kafka offset in a Postgres table inside the
same transaction as the data write, and seek to that stored offset on startup instead
of trusting Kafka's offset store. This makes the data write and the offset advance
atomic. It is deliberately not implemented here, because at-least-once plus an
idempotent sink already gives effectively-once at rest and keeps the project at a
mid-level scope that stays fully defensible.

## Design decisions

Two-tier dead-letter queue. Malformed or schema-invalid events are rejected at the
producer stage and never reach the main topic. Valid events that fail processing after
retries are dead-lettered at the consumer stage. Both stages write the same
self-describing envelope to a single canonical Kafka topic (`recent-changes.dlq`). A
Dagster loader projects that topic into the queryable `dead_letter_events` table,
idempotently, using a dedup key (`topic:partition:offset` for consumer-stage failures,
a payload hash for producer-stage failures).

Partition by `meta.domain`. Keying by wiki domain gives per-wiki ordering and lets the
consumer group scale up to the partition count. The known tradeoff is skew: a few high
traffic wikis dominate the change volume (in practice `commons.wikimedia.org` and the
large Wikipedia editions), so their partitions run hotter than the others. This is
acceptable here because the sink is idempotent, so cross-partition ordering is not
required for correctness.

DO NOTHING versus DO UPDATE. The landing table uses `ON CONFLICT (event_id) DO NOTHING`
because events are immutable, so a duplicate is a no-op. The rollup tables use
`ON CONFLICT (domain, minute_bucket) DO UPDATE` because each scheduled run recomputes a
trailing window and overwrites the bucket with the freshly computed value. That makes
recomputation idempotent and lets the current partial minute and any late-arriving rows
converge to the correct value.

Generated columns. In `domain_bot_ratio_1m`, `human_count` and `bot_ratio` are Postgres
generated columns derived from the stored counts. The Dagster asset writes only
`total_count` and `bot_count`, so the ratio can never drift from the counts and the
database rejects any attempt to write the derived values directly.

Dagster reads landed data and never runs the stream. `recent_changes` is modelled as an
external Dagster asset that the rollups and checks depend on but that Dagster does not
materialize. The producer and consumer are always-on services outside Dagster. Dagster
only reads what has landed and writes the rollup and dead-letter tables.

Failure taxonomy. The consumer distinguishes transient database errors (connection or
operational problems) from permanent, record-specific errors (integer overflow, a
constraint violation). Transient errors are retried and never dead-lettered. Permanent
errors are isolated per record and dead-lettered as `processing_failed`. A batch that
hits a permanent error falls back to per-record writes to persist the good rows and
isolate the poison one. If the database stays down past the retry budget, the consumer
stalls and exits without committing, so the batch is safely re-read on restart.

## Engineering tradeoffs

- Three partitions for the scaling story. The stream runs at tens to low hundreds of
  events per second, which a single Python consumer handles comfortably, so one
  partition would functionally suffice. Three partitions exist to demonstrate consumer
  group parallelism and rebalancing, not because throughput requires them.
- Single broker, replication factor 1. Redpanda runs as one broker in dev-container
  mode. This is portfolio and local scale, not a highly available cluster.
- Not exactly-once to the external sink. As described above, the pipeline is
  at-least-once plus an idempotent sink. It does not claim exactly-once.
- Simplified Dagster deployment. The webserver and daemon share one image with the code
  baked in. Splitting the user code into a separate gRPC code server, which lets you
  redeploy code without restarting the webserver and daemon, is a natural production
  step that is intentionally left out here.
- confluent-kafka over a stream processor. A plain Python consumer was chosen over
  Flink or Spark on purpose, so every line is defensible and the real streaming
  concepts (consumer groups, offsets, delivery semantics, backpressure) are still
  exercised.
- Scheduler needs adequate local resources. The Dagster daemon can hit code-server
  heartbeat timeouts on a memory-constrained Docker setup, which stops the minute
  schedule from firing. Giving Docker more memory resolves it; regardless, the assets
  can always be run directly with `dagster asset materialize --select
  domain_activity_1m,domain_bot_ratio_1m,dead_letter_events -m dagster_pipeline.definitions`,
  which is how the rollups are verified.

## Data model

| Table                 | Grain / key                     | Notes                                             |
|-----------------------|---------------------------------|---------------------------------------------------|
| `recent_changes`      | `event_id` (PK)                 | Landing table; idempotency key; immutable events  |
| `domain_activity_1m`  | `(domain, minute_bucket)` (PK)  | Edits per minute and byte-delta throughput        |
| `domain_bot_ratio_1m` | `(domain, minute_bucket)` (PK)  | Bot vs human; `human_count`/`bot_ratio` generated |
| `dead_letter_events`  | surrogate id, unique `dedup_key`| Queryable dead letters; replay basis              |

## Ports

| Service            | Host port | Purpose                                     |
|--------------------|-----------|---------------------------------------------|
| Redpanda (Kafka)   | 19092     | Kafka API from the host                      |
| Redpanda Console   | 8080      | Web UI for topics, groups, and the DLQ       |
| Schema Registry    | 18081     | Redpanda schema registry (host access)       |
| HTTP Proxy         | 18082     | Redpanda pandaproxy (host access)            |
| Admin API          | 9644      | Redpanda admin API                           |
| Postgres           | 5432      | Application database and Dagster metadata     |
| Dagster UI         | 3000      | Assets, checks, schedules, and runs          |
