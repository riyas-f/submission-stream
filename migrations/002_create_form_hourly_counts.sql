-- Live counts per form per hour, written by the Flink job.
-- The primary key is what the Flink JDBC sink upserts on.
CREATE TABLE IF NOT EXISTS form_hourly_counts (
    form_id     TEXT      NOT NULL,
    hour        TIMESTAMP NOT NULL,
    submissions BIGINT    NOT NULL,
    PRIMARY KEY (form_id, hour)
);
