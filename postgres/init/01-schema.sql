-- ============================================================================
-- Application schema for wiki-stream-pipeline (database: wikistream)
--
-- Runs automatically on first container init (docker-entrypoint-initdb.d) and is
-- safe to re-apply at any time -- every statement is idempotent. Re-apply
-- against a running stack without wiping data with:  make schema
--
-- Idempotency mechanism: recent_changes.event_id is the primary key and equals
-- the EventStreams meta.id. The consumer upserts with
-- ON CONFLICT (event_id) DO NOTHING, so at-least-once redelivery and replay
-- never create duplicate rows.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- Landing table: one row per validated recent-changes event.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS recent_changes (
    event_id         TEXT        PRIMARY KEY,           -- = meta.id; the idempotency key
    domain           TEXT        NOT NULL,              -- partition key, e.g. en.wikipedia.org
    wiki             TEXT,                              -- db name, e.g. enwiki
    change_type      TEXT        NOT NULL,              -- edit | new | log | categorize | ...
    namespace        INTEGER,
    title            TEXT,
    comment          TEXT,
    username         TEXT,                              -- may be an IP for anonymous edits
    is_bot           BOOLEAN     NOT NULL DEFAULT FALSE,
    is_minor         BOOLEAN     NOT NULL DEFAULT FALSE,
    rc_id            BIGINT,                            -- wiki-local recent-change id (nullable)
    old_length       INTEGER,
    new_length       INTEGER,
    byte_delta       INTEGER,                           -- new_length - old_length (nullable)
    old_revision     BIGINT,
    new_revision     BIGINT,
    event_time       TIMESTAMPTZ NOT NULL,              -- from the event's unix timestamp (UTC)
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT now() -- when the consumer wrote the row
);

COMMENT ON TABLE  recent_changes IS 'Validated Wikipedia recent-changes events, one row per event_id (idempotency key).';
COMMENT ON COLUMN recent_changes.event_id IS 'EventStreams meta.id; primary key and idempotency key for at-least-once-safe upserts.';
COMMENT ON COLUMN recent_changes.event_time IS 'Event time derived from the source unix timestamp (UTC).';

-- Per-wiki windowed reads (aggregations group by domain over an event_time window).
CREATE INDEX IF NOT EXISTS ix_recent_changes_domain_time
    ON recent_changes (domain, event_time);

-- Global time-window reads (freshness / quality checks scan a recent window).
CREATE INDEX IF NOT EXISTS ix_recent_changes_event_time
    ON recent_changes (event_time);

-- ----------------------------------------------------------------------------
-- Aggregate 1: per-domain, per-minute activity + byte-delta throughput.
-- Grain (domain, minute_bucket) => change_count is edits-per-minute.
-- Written by a Dagster asset with ON CONFLICT (domain, minute_bucket) upsert.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS domain_activity_1m (
    domain             TEXT        NOT NULL,
    minute_bucket      TIMESTAMPTZ NOT NULL,             -- date_trunc('minute', event_time)
    change_count       BIGINT      NOT NULL,             -- events this domain-minute (= edits/min)
    byte_delta_sum     BIGINT      NOT NULL DEFAULT 0,   -- net bytes changed (may be negative)
    byte_delta_abs_sum BIGINT      NOT NULL DEFAULT 0,   -- gross bytes changed (churn)
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (domain, minute_bucket)
);

COMMENT ON TABLE domain_activity_1m IS 'Per-domain per-minute change counts and byte-delta throughput. Top active wikis are derived by ordering this table over a window.';

-- Order-by-time reads for dashboards / top-wikis-in-window queries.
CREATE INDEX IF NOT EXISTS ix_domain_activity_1m_bucket
    ON domain_activity_1m (minute_bucket);

-- ----------------------------------------------------------------------------
-- Aggregate 2: per-domain, per-minute bot-vs-human ratio.
-- human_count and bot_ratio are generated from the stored counts so they can
-- never drift; the Dagster asset writes only total_count and bot_count.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS domain_bot_ratio_1m (
    domain        TEXT         NOT NULL,
    minute_bucket TIMESTAMPTZ  NOT NULL,
    total_count   BIGINT       NOT NULL,
    bot_count     BIGINT       NOT NULL DEFAULT 0,
    human_count   BIGINT       GENERATED ALWAYS AS (total_count - bot_count) STORED,
    bot_ratio     NUMERIC(5,4) GENERATED ALWAYS AS (
                      round(bot_count::numeric / NULLIF(total_count, 0), 4)
                  ) STORED,
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (domain, minute_bucket)
);

COMMENT ON TABLE domain_bot_ratio_1m IS 'Per-domain per-minute bot vs human counts; human_count and bot_ratio are generated columns derived from total_count and bot_count.';

CREATE INDEX IF NOT EXISTS ix_domain_bot_ratio_1m_bucket
    ON domain_bot_ratio_1m (minute_bucket);

-- ----------------------------------------------------------------------------
-- Dead-letter inspection table. The Kafka DLQ topic (recent-changes.dlq) is the
-- canonical, durable store; this table is the queryable convenience and the
-- basis for replay. Idempotent inserts via ON CONFLICT (dedup_key) DO NOTHING.
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dead_letter_events (
    id               BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dedup_key        TEXT        NOT NULL UNIQUE,   -- writer-computed; makes DLQ->table loads idempotent
    stage            TEXT        NOT NULL,          -- producer | consumer
    reason           TEXT        NOT NULL,          -- schema_validation_failed | json_decode_error | processing_failed
    error_detail     TEXT,                          -- validation / exception summary
    event_id         TEXT,                          -- best-effort meta.id (NULL when unextractable)
    source_topic     TEXT,                          -- original topic (consumer-stage failures)
    source_partition INTEGER,
    source_offset    BIGINT,
    retry_count      INTEGER     NOT NULL DEFAULT 0,
    schema_version   TEXT,
    raw_payload      TEXT        NOT NULL,           -- lossless original payload (works even for non-JSON)
    payload_json     JSONB,                          -- parsed projection when raw is valid JSON (queryable)
    failed_at        TIMESTAMPTZ,                    -- when the failure occurred (from the envelope)
    dead_lettered_at TIMESTAMPTZ NOT NULL DEFAULT now(),  -- when this row was written
    replayed_at      TIMESTAMPTZ                     -- set once successfully replayed (NULL = pending)
);

COMMENT ON TABLE  dead_letter_events IS 'Queryable dead-letter store and replay basis. The Kafka topic recent-changes.dlq is canonical; rows here are idempotent by dedup_key.';
COMMENT ON COLUMN dead_letter_events.dedup_key IS 'Deterministic per-dead-letter key (source topic:partition:offset, or a payload hash for producer-stage) enabling ON CONFLICT DO NOTHING.';
COMMENT ON COLUMN dead_letter_events.raw_payload IS 'Original payload stored losslessly as text; malformed JSON cannot be stored as JSONB.';

-- Inspect-by-reason / stage (DLQ summary asset + operator triage).
CREATE INDEX IF NOT EXISTS ix_dead_letter_stage_reason
    ON dead_letter_events (stage, reason);

-- Time filtering.
CREATE INDEX IF NOT EXISTS ix_dead_letter_dead_lettered_at
    ON dead_letter_events (dead_lettered_at);

-- Replay queue: efficiently find not-yet-replayed dead letters.
CREATE INDEX IF NOT EXISTS ix_dead_letter_pending_replay
    ON dead_letter_events (dead_lettered_at)
    WHERE replayed_at IS NULL;
