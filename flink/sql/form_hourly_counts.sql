-- Live count of submissions per form per hour.
-- Kafka topic (Debezium change events) -> continuous GROUP BY -> upsert into Postgres.

SET 'pipeline.name' = 'form-hourly-counts';

-- All hour maths is done in UTC, the same as the database.
SET 'table.local-time-zone' = 'UTC';

-- Debezium delivers at-least-once: after a restart it can send an event again.
-- With this setting and the PRIMARY KEY below, Flink keeps the last row per id
-- in state and drops repeats, so a resent event is not counted twice.
SET 'table.exec.source.cdc-events-duplicate' = 'true';

-- Source: one event per row change in public.submissions.
-- Only the columns the count needs are declared, which keeps Flink's state small.
CREATE TABLE submissions (
  id         BIGINT,
  form_id    STRING,
  -- Debezium sends a Postgres "timestamp" as microseconds since 1970-01-01,
  -- so it is read as a number and converted below.
  created_at BIGINT,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'app.public.submissions',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-form-hourly-counts',
  -- a new job reads the topic from the start; a restored job continues from
  -- the offsets saved in its checkpoint
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'debezium-json',
  'debezium-json.schema-include' = 'true'
);

-- Sink: declaring the primary key makes the JDBC connector write with
-- INSERT ... ON CONFLICT (form_id, hour) DO UPDATE, so writing a count again is harmless.
CREATE TABLE form_hourly_counts (
  form_id     STRING,
  `hour`      TIMESTAMP(3),
  submissions BIGINT,
  PRIMARY KEY (form_id, `hour`) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://db:5432/submissions',
  'table-name' = 'form_hourly_counts',
  'username' = 'app',
  'password' = 'app',
  'sink.buffer-flush.interval' = '1s'
);

-- A plain GROUP BY, not a time window: the count for a bucket is updated on
-- every event and stays open, so a late or replayed row still lands in the right hour.
INSERT INTO form_hourly_counts
SELECT form_id, `hour`, COUNT(*) AS submissions
FROM (
  SELECT
    form_id,
    -- cut the microsecond value down to the start of its hour (3,600,000,000 microseconds),
    -- then turn it into a timestamp
    CAST(
      TO_TIMESTAMP_LTZ((created_at - MOD(created_at, 3600000000)) / 1000, 3)
      AS TIMESTAMP(3)
    ) AS `hour`
  FROM submissions
)
GROUP BY form_id, `hour`;
