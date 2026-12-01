-- Spark SQL for LR4. Named blocks are executed by lab4_maintenance.py.
-- Values such as snapshot_id come from actual metadata, never invented constants.

-- @section snapshots
SELECT snapshot_id, committed_at, operation FROM lake.clean.events.snapshots ORDER BY committed_at;

-- @section files
SELECT file_path, file_size_in_bytes, record_count, partition
FROM lake.clean.events.files WHERE content = 0 ORDER BY file_path;

-- @section partitions
SELECT partition, count(*) AS data_files, avg(file_size_in_bytes) AS mean_bytes,
       sum(record_count) AS rows
FROM lake.clean.events.files WHERE content = 0 GROUP BY partition ORDER BY partition;

-- @section count
SELECT count(*) AS n FROM lake.clean.events;

-- @section period_count
SELECT count(*) AS n FROM lake.clean.events
WHERE event_time >= TIMESTAMP '${last_from}' AND event_time < TIMESTAMP '${last_to}';

-- @section bad_append
INSERT INTO lake.clean.events
(event_key,event_time,received_at,source,wiki,type,title,namespace,`user`,minor,`timestamp`,`length`,meta)
SELECT event_key,event_time,received_at,source,wiki,type,title,namespace,`user`,minor,`timestamp`,`length`,meta
FROM lake.clean.events
WHERE event_time >= TIMESTAMP '${last_from}' AND event_time < TIMESTAMP '${last_to}';

-- @section previous_snapshot
SELECT count(*) AS n FROM lake.clean.events VERSION AS OF ${before_snapshot};

-- @section rollback
CALL lake.system.rollback_to_snapshot('clean.events', ${before_snapshot});

-- @section compact
CALL lake.system.rewrite_data_files(table => 'clean.events');

-- @section expire
CALL lake.system.expire_snapshots(table => 'clean.events',
    older_than => TIMESTAMP '${cutoff}', retain_last => 1);

-- @section evolve
ALTER TABLE lake.clean.events ADD COLUMN bot BOOLEAN;

-- @section old_rows_null
SELECT count(*) AS rows, count(bot) AS non_null_bot FROM lake.clean.events;
