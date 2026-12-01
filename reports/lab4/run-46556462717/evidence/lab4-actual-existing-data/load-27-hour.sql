SET VARIABLE load_from = TIMESTAMPTZ '2026-10-19T20:00:00+00:00';
SET VARIABLE load_to = TIMESTAMPTZ '2026-10-19T21:00:00+00:00';
SET VARIABLE clean_glob = 's3://lake/clean/events/event_date=2026-10-19/*.parquet';
SET VARIABLE load_from = coalesce(getvariable('load_from'), TIMESTAMPTZ '2026-10-19 00:00:00+00');
SET VARIABLE load_to = coalesce(getvariable('load_to'), getvariable('load_from') + INTERVAL 1 DAY);
SET VARIABLE clean_glob = coalesce(getvariable('clean_glob'), 's3://lake/clean/events/event_date=*/*.parquet');
SET TimeZone = 'UTC';
-- One writer, one small day -> one data file. The last day is loaded 24 times by hour.
SET threads = 1;
SELECT CASE WHEN getvariable('load_from') < getvariable('load_to') THEN true
            ELSE error('load_from must precede load_to') END;
CREATE OR REPLACE TEMP VIEW period_rows AS
SELECT event_key, event_time, received_at, source, wiki, type, title,
       namespace, "user", minor, "timestamp", "length", meta
FROM read_parquet(getvariable('clean_glob'), hive_partitioning = true, union_by_name = true)
WHERE event_time >= getvariable('load_from') AND event_time < getvariable('load_to');
-- Missing source files fail before DELETE; an explicitly empty period is not a fake load.
SELECT CASE WHEN count(*) > 0 THEN true ELSE error('empty source period') END FROM period_rows;
BEGIN TRANSACTION;
DELETE FROM lake.clean.events
WHERE event_time >= getvariable('load_from') AND event_time < getvariable('load_to');
INSERT INTO lake.clean.events
    (event_key, event_time, received_at, source, wiki, type, title,
     namespace, "user", minor, "timestamp", "length", meta)
SELECT event_key, event_time, received_at, source, wiki, type, title,
       namespace, "user", minor, "timestamp", "length", meta
FROM period_rows ORDER BY event_time, event_key;
COMMIT;
SELECT * FROM iceberg_metadata(lake.clean.events);
-- Bind the table identifier outside a correlated subquery: DuckDB otherwise
-- interprets lake.clean.events as a lateral column from the outer event scan.
WITH snapshot_info AS (
    SELECT arg_max(snapshot_id, sequence_number) AS snapshot_id, count(*) AS snapshot_count
    FROM iceberg_snapshots(lake.clean.events)
), period_counts AS (
    SELECT count(*) AS period_rows, count(DISTINCT event_key) AS period_unique_keys
    FROM lake.clean.events
    WHERE event_time >= getvariable('load_from') AND event_time < getvariable('load_to')
)
SELECT * FROM period_counts CROSS JOIN snapshot_info;
