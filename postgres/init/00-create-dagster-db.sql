-- Create a dedicated database for Dagster's run/event/schedule storage.
-- Application data lives in the default POSTGRES_DB (wikistream); Dagster's own
-- metadata is isolated here in the SAME Postgres instance. Runs once, on first
-- initialization (empty data volume), as part of docker-entrypoint-initdb.d.
CREATE DATABASE dagster;
