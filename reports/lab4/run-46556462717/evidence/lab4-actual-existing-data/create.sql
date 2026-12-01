-- DuckDB 1.5.5, подключение через data/duckdb/init.sql.
SET TimeZone = 'UTC';
CREATE SCHEMA IF NOT EXISTS lake.clean;
CREATE TABLE IF NOT EXISTS lake.clean.events (
    event_key VARCHAR NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    source VARCHAR NOT NULL,
    wiki VARCHAR NOT NULL,
    type VARCHAR NOT NULL,
    title VARCHAR,
    namespace BIGINT,
    "user" VARCHAR,
    minor BOOLEAN,
    "timestamp" BIGINT,
    "length" STRUCT(old BIGINT, new BIGINT),
    meta STRUCT(id VARCHAR, dt TIMESTAMPTZ, domain VARCHAR, stream VARCHAR) NOT NULL
) PARTITIONED BY (day(event_time))
WITH ('format-version' = '2', 'write.delete.mode' = 'merge-on-read',
      'write.update.mode' = 'merge-on-read');
