SET VARIABLE day = coalesce(getvariable('day'), DATE '2026-10-12');
SET TimeZone='UTC';
SET VARIABLE raw_files = coalesce(getvariable('raw_files'), [
  's3://lake/raw/*/dt=' || getvariable('day') || '/**/*.jsonl.gz',
  's3://lake/raw/*/dt=' || (getvariable('day') + 1) || '/**/*.jsonl.gz']);
SET VARIABLE clean_output = coalesce(getvariable('clean_output'),
  's3://lake/clean/events/event_date=' || getvariable('day') || '/events.parquet');

-- Input paths are raw D and D+1. History dt is EVENT date, not received_at.
-- The Python launcher supplies an explicit file manifest and checks D+1 first.
-- LAB3_INPUT_VIEW_BEGIN
CREATE OR REPLACE TEMP VIEW lake_raw AS
SELECT json, filename,
       TRY_CAST(regexp_extract(filename, '/dt=([0-9]{4}-[0-9]{2}-[0-9]{2})/', 1) AS DATE) AS raw_date,
       contains(filename, '/history/') AS from_history
FROM read_json_objects(getvariable('raw_files'), format='newline_delimited',
                       compression='gzip', filename=true, hive_partitioning=false,
                       maximum_object_size=1048576);
-- LAB3_INPUT_VIEW_END
-- LAB3_COUNTS_BEGIN
CREATE OR REPLACE TEMP TABLE lake_input_counts AS
SELECT count(*) AS input_rows,
       count_if(raw_date = getvariable('day')) AS raw_partition_D_rows,
       count_if(raw_date = getvariable('day') + 1) AS raw_Dplus1_rows
FROM lake_raw;
-- LAB3_COUNTS_END
-- LAB3_READY_BEGIN
SELECT CASE WHEN sum(raw_Dplus1_rows) > 0 THEN true
            ELSE error('Raw D+1 is absent: day remains pending, no clean partition is written') END
FROM lake_input_counts;
-- LAB3_READY_END

-- Strings are read from JSON explicitly; JSON types are checked before casts.
-- A missing length on log events remains NULL, never a fabricated zero.
-- LAB3_CANDIDATES_BEGIN
CREATE OR REPLACE TEMP TABLE lake_candidates AS
WITH source_fields AS MATERIALIZED (
  -- Extract the path list once. Repeating JSON extraction over the full large
  -- object for every validation expression otherwise consumes excessive memory.
  SELECT filename,raw_date,from_history,md5(CAST(json AS VARCHAR)) AS input_hash,
         json_extract(json, ['$.event_key','$.event_time','$.received_at','$.source','$.wiki','$.type','$.title','$.namespace','$.user','$.minor','$.timestamp','$.length','$.length.old','$.length.new','$.meta.id','$.meta.dt','$.meta.domain','$.meta.stream','$.bot','$.meta']) AS f
  FROM lake_raw
), values_from_json AS NOT MATERIALIZED (
  SELECT f, input_hash, filename, raw_date, from_history,
         json_extract_string(f[1],'$') AS event_key,
         TRY_CAST(json_extract_string(f[2],'$') AS TIMESTAMPTZ) AS event_time,
         TRY_CAST(json_extract_string(f[3],'$') AS TIMESTAMPTZ) AS received_at,
         json_extract_string(f[4],'$') AS source,
         json_extract_string(f[5],'$') AS wiki,
         json_extract_string(f[6],'$') AS type,
         json_extract_string(f[7],'$') AS title,
         TRY_CAST(json_extract_string(f[8],'$') AS BIGINT) AS namespace,
         json_extract_string(f[9],'$') AS "user",
         TRY_CAST(json_extract_string(f[10],'$') AS BOOLEAN) AS minor,
         TRY_CAST(json_extract_string(f[11],'$') AS BIGINT) AS timestamp,
         CASE WHEN json_type(f[12]) = 'OBJECT' THEN
           struct_pack(old := TRY_CAST(json_extract_string(f[13],'$') AS BIGINT),
                       new := TRY_CAST(json_extract_string(f[14],'$') AS BIGINT)) END AS length,
         struct_pack(id := json_extract_string(f[15],'$'),
                     dt := TRY_CAST(json_extract_string(f[16],'$') AS TIMESTAMPTZ),
                     domain := json_extract_string(f[17],'$'),
                     stream := json_extract_string(f[18],'$')) AS meta,
         TRY_CAST(json_extract_string(f[19],'$') AS BOOLEAN) AS bot
  FROM source_fields
  WHERE TRY_CAST(json_extract_string(f[2],'$') AS TIMESTAMPTZ) IS NULL
     OR CAST(TRY_CAST(json_extract_string(f[2],'$') AS TIMESTAMPTZ) AS DATE) = getvariable('day')
)
SELECT event_key,event_time,received_at,source,wiki,type,title,namespace,"user",minor,timestamp,length,meta,bot,
       filename,raw_date,from_history,input_hash AS tie_key,
       CASE
         WHEN coalesce(json_extract_string(f[17],'$'),'') = 'canary' THEN 'canary'
         WHEN source IS DISTINCT FROM 'wiki' OR wiki IS DISTINCT FROM 'enwiki' THEN 'outside_variant'
         WHEN event_key IS NULL OR event_key = '' OR meta.id IS DISTINCT FROM event_key THEN 'invalid_key'
         WHEN type IS NULL OR type = '' THEN 'invalid_type'
         WHEN event_time IS NULL OR received_at IS NULL OR meta.dt IS NULL THEN 'invalid_time'
         WHEN NOT (regexp_full_match(json_extract_string(f[2],'$'), '[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})')
                   AND regexp_full_match(json_extract_string(f[3],'$'), '[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})')
                   AND regexp_full_match(json_extract_string(f[16],'$'), '[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})')) THEN 'invalid_time_format'
         -- Inspect source digits too: TIMESTAMPTZ parsing can truncate the
         -- seventh fractional digit before epoch_us can detect it.
         WHEN regexp_matches(json_extract_string(f[2],'$'), '\.[0-9]{3}[0-9]*[1-9][0-9]*(Z|[+-][0-9]{2}:[0-9]{2})$')
           OR regexp_matches(json_extract_string(f[3],'$'), '\.[0-9]{3}[0-9]*[1-9][0-9]*(Z|[+-][0-9]{2}:[0-9]{2})$')
           OR regexp_matches(json_extract_string(f[16],'$'), '\.[0-9]{3}[0-9]*[1-9][0-9]*(Z|[+-][0-9]{2}:[0-9]{2})$')
           OR epoch_us(event_time) % 1000 <> 0 OR epoch_us(received_at) % 1000 <> 0 OR epoch_us(meta.dt) % 1000 <> 0 THEN 'submillisecond_time'
         WHEN event_time IS DISTINCT FROM meta.dt THEN 'invalid_time_mismatch'
         WHEN NOT (coalesce((
           json_type(f[1]) = 'VARCHAR'
           AND json_type(f[2]) = 'VARCHAR'
           AND json_type(f[3]) = 'VARCHAR'
           AND json_type(f[4]) = 'VARCHAR'
           AND json_type(f[5]) = 'VARCHAR'
           AND json_type(f[6]) = 'VARCHAR'
           AND json_type(f[20]) = 'OBJECT'
           AND json_type(f[15]) = 'VARCHAR'
           AND json_type(f[16]) = 'VARCHAR'
           AND (json_type(f[7]) IS NULL OR json_type(f[7]) IN ('NULL','VARCHAR'))
           AND (json_type(f[9]) IS NULL OR json_type(f[9]) IN ('NULL','VARCHAR'))
           AND (json_type(f[17]) IS NULL OR json_type(f[17]) IN ('NULL','VARCHAR'))
           AND (json_type(f[18]) IS NULL OR json_type(f[18]) IN ('NULL','VARCHAR'))
           AND (json_type(f[8]) IS NULL OR json_type(f[8]) = 'NULL' OR (json_type(f[8]) IN ('BIGINT','UBIGINT') AND TRY_CAST(json_extract_string(f[8],'$') AS BIGINT) IS NOT NULL))
           AND (json_type(f[11]) IS NULL OR json_type(f[11]) = 'NULL' OR (json_type(f[11]) IN ('BIGINT','UBIGINT') AND TRY_CAST(json_extract_string(f[11],'$') AS BIGINT) IS NOT NULL))
           AND (json_type(f[13]) IS NULL OR json_type(f[13]) = 'NULL' OR (json_type(f[13]) IN ('BIGINT','UBIGINT') AND TRY_CAST(json_extract_string(f[13],'$') AS BIGINT) IS NOT NULL))
           AND (json_type(f[14]) IS NULL OR json_type(f[14]) = 'NULL' OR (json_type(f[14]) IN ('BIGINT','UBIGINT') AND TRY_CAST(json_extract_string(f[14],'$') AS BIGINT) IS NOT NULL))
           AND (json_type(f[10]) IS NULL OR json_type(f[10]) IN ('NULL','BOOLEAN'))
           AND (json_type(f[19]) IS NULL OR json_type(f[19]) IN ('NULL','BOOLEAN'))
           AND (json_type(f[12]) IS NULL OR json_type(f[12]) IN ('NULL','OBJECT'))), false)) THEN 'invalid_type'
         ELSE NULL
       END AS invalid_reason
FROM values_from_json
-- Do not materialise the other event day's wide fields. Both raw partitions
-- are read, but only D (and unclassifiable bad timestamps) need cleaning.
WHERE event_time IS NULL OR CAST(event_time AS DATE) = getvariable('day');
-- LAB3_CANDIDATES_END

-- Stable winner makes repeated runs independent of S3 listing order.
-- LAB3_FINAL_BEGIN
CREATE OR REPLACE TEMP TABLE clean_events_D AS
SELECT event_key,event_time,received_at,source,wiki,type,title,namespace,"user",minor,timestamp,length,meta,bot,
       CAST(event_time AS DATE) AS event_date
FROM lake_candidates
WHERE invalid_reason IS NULL AND CAST(event_time AS DATE) = getvariable('day')
QUALIFY row_number() OVER (
  PARTITION BY event_key ORDER BY received_at,event_time,filename,tie_key) = 1;

-- Exactly one deterministic object in exactly one event-date partition.
COPY (SELECT * EXCLUDE(event_date) FROM clean_events_D ORDER BY event_key)
TO (getvariable('clean_output'))
(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880, OVERWRITE_OR_IGNORE true);

CREATE OR REPLACE TEMP TABLE lab3_clean_stats AS
SELECT getvariable('day') AS day,
       (SELECT sum(input_rows) FROM lake_input_counts) AS input_rows,
       (SELECT sum(raw_partition_D_rows) FROM lake_input_counts) AS raw_partition_D_rows,
       count_if(CAST(event_time AS DATE) = getvariable('day')) AS event_D_rows_before_rules,
       count_if(invalid_reason IS NOT NULL) AS invalid_D_or_unknown_time_rows,
       count_if(invalid_reason IS NULL AND CAST(event_time AS DATE) = getvariable('day')) AS valid_D_rows_before_dedup,
       count_if(invalid_reason IS NULL AND CAST(event_time AS DATE) = getvariable('day')
                AND NOT from_history AND raw_date = getvariable('day')+1) AS late_stream_Dplus1_rows,
       count_if(invalid_reason IS NULL AND CAST(event_time AS DATE) = getvariable('day')
                AND from_history AND CAST(received_at AS DATE) > getvariable('day')+1) AS history_received_late_rows,
       (SELECT count(*) FROM clean_events_D) AS clean_rows,
       count_if(invalid_reason IS NULL AND CAST(event_time AS DATE) = getvariable('day')) -
         (SELECT count(*) FROM clean_events_D) AS duplicate_D_rows_removed
FROM lake_candidates;
SELECT * FROM lab3_clean_stats;
-- LAB3_FINAL_END
