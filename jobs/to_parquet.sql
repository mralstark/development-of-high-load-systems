-- Variant 025, LR2. Both source layers are read; raw is never modified.
-- Docker CLI defaults work directly. Python runner can set these SQL variables.
SET threads=2;
SET memory_limit='512MB';
SET max_temp_directory_size='4GB';
SET TimeZone='UTC';
SET temp_directory=coalesce(getvariable('lab2_temp_root'), '/data/duckdb/tmp');
SET VARIABLE raw_files=coalesce(getvariable('raw_files'), ['/data/raw/history/**/*.jsonl.gz','/data/raw/stream/**/*.jsonl.gz']);
SET VARIABLE parquet_root=coalesce(getvariable('parquet_root'), '/data/duckdb/parquet/events');

CREATE OR REPLACE TEMP VIEW lab2_raw AS
SELECT * FROM read_json(getvariable('raw_files'), format='newline_delimited', compression='gzip',
    filename=true, hive_partitioning=false, columns={
    event_key:'VARCHAR',event_time:'TIMESTAMPTZ',received_at:'TIMESTAMPTZ',
    source:'VARCHAR',wiki:'VARCHAR',type:'VARCHAR',title:'VARCHAR',namespace:'BIGINT',
    user:'VARCHAR',minor:'BOOLEAN',timestamp:'BIGINT',bot:'BOOLEAN',
    length:'STRUCT(old BIGINT,new BIGINT)',
    meta:'STRUCT(id VARCHAR,dt TIMESTAMPTZ,domain VARCHAR,stream VARCHAR)'});

-- Fail rather than silently declare malformed source data converted.
SELECT CASE WHEN count(*) FILTER(WHERE event_key IS NULL OR event_key='' OR
    event_time IS NULL OR received_at IS NULL OR source IS DISTINCT FROM 'wiki' OR
    wiki IS DISTINCT FROM 'enwiki' OR type IS NULL OR type='' OR
    meta.id IS DISTINCT FROM event_key OR meta.dt IS DISTINCT FROM event_time OR
    meta.domain='canary' OR epoch_us(event_time)%1000<>0 OR epoch_us(received_at)%1000<>0)>0
    THEN error('raw rows violate variant 025 required fields/time/filter; inspect source')
    ELSE count(*) END AS checked_input_rows FROM lab2_raw;

CREATE OR REPLACE TEMP TABLE lab2_events AS
SELECT event_key,event_time,received_at,source,wiki,type,title,namespace,"user",minor,
       "timestamp",length,meta,bot,CAST(event_time AS DATE) AS event_date
FROM lab2_raw
QUALIFY row_number() OVER(PARTITION BY event_key ORDER BY received_at,filename)=1;

-- New day is chosen from existing source files, not a new network collection.
SET VARIABLE lab2_new_day=(SELECT max(event_date) FROM lab2_events);

-- LR2_V1_BEGIN: recreate the earlier-day V1 dataset. OVERWRITE clears stale files.
COPY (SELECT event_key,event_time,received_at,source,wiki,type,title,namespace,"user",
             minor,"timestamp",length,meta,event_date
      FROM lab2_events WHERE event_date<getvariable('lab2_new_day'))
TO (getvariable('parquet_root'))
(FORMAT PARQUET,PARTITION_BY(event_date),COMPRESSION zstd,ROW_GROUP_SIZE 122880,OVERWRITE true);
-- LR2_V1_END

-- LR2_V2_BEGIN: only the new day's directory is replaced, never earlier partitions.
-- PER_THREAD_OUTPUT creates that directory; its event_date is the Hive partition key.
COPY (SELECT event_key,event_time,received_at,source,wiki,type,title,namespace,"user",
             minor,"timestamp",length,meta,bot
      FROM lab2_events WHERE event_date=getvariable('lab2_new_day'))
TO (getvariable('parquet_root') || '/event_date=' || CAST(getvariable('lab2_new_day') AS VARCHAR))
(FORMAT PARQUET,PER_THREAD_OUTPUT true,COMPRESSION zstd,ROW_GROUP_SIZE 122880,OVERWRITE true);
-- LR2_V2_END

-- Old physical files have no bot field. union_by_name provides NULL for them.
SELECT event_date,count(*) AS events,count(bot) AS bot_not_null
FROM read_parquet(getvariable('parquet_root') || '/**/*.parquet',union_by_name=true,hive_partitioning=true)
GROUP BY event_date ORDER BY event_date;
