# Submission API with live aggregation

A small Go service that stores form submissions and never stores the same one twice, a load test that proves it with 100,000 requests, and a Flink job that keeps a live count of submissions per form per hour.

```
Load test -> Go API -> Postgres -> Debezium -> Kafka -> Flink -> form_hourly_counts
```

![Flow diagram](machine_test_flow_with_kafka.png)

- The API only writes to Postgres. It knows nothing about Kafka or Flink.
- Debezium reads Postgres's change log (the WAL) and publishes one event per new row to Kafka.
- Flink reads the topic, counts per form and hour, and upserts the counts into the `form_hourly_counts` table.

| Folder | What is in it |
| --- | --- |
| `cmd/api` | The API server: config, pool, migrations on startup, graceful shutdown |
| `cmd/loadtest` | The load test |
| `internal/submission` | The submission model and input validation |
| `internal/store` | All SQL: insert without duplicates, paginated list |
| `internal/httpapi` | Routes and handlers |
| `internal/migrate` | Applies the SQL files in `migrations/` |
| `migrations/` | Table definitions |
| `connect/` | The Debezium connector config |
| `flink/` | The Flink image (`Dockerfile`) and the job (`sql/form_hourly_counts.sql`) |
| `scripts/` | One script per step: connector, Flink job, verify, live view, crash demo, reset |

## Requirements

- Docker with Compose v2, and about 6 GB of memory for containers. The limits are: db 1 CPU / 1 GB, kafka 1 / 1 GB, connect 0.5 / 1 GB, jobmanager 0.5 / 1 GB, taskmanager 1 / 2 GB.
- Go 1.22 or newer. The API and the load test run on the host with `go run`.
- bash and curl for the scripts. On Windows, use Git Bash.
- `make` is optional. Every target is a single command, and both forms are shown below.

| Port on the host | Service |
| --- | --- |
| 8080 | API |
| 5433 | Postgres (5432 inside Docker; 5432 on the host is often taken by a local Postgres) |
| 29092 | Kafka, for tools on the host. Containers use `kafka:9092` |
| 8083 | Kafka Connect (Debezium) REST API |
| 8081 | Flink web UI and REST API |

## How to run

Run the steps in this order. The order matters, and each step says why.

1. **Start the containers.** Postgres (with `wal_level=logical`), Kafka, Kafka Connect and Flink. The first run downloads about 3 GB of images and builds the Flink image, so it depends on your connection. After that it takes one to two minutes.
   ```bash
   make up            # docker compose up -d --build --wait
   ```
2. **Start the API** and leave it running in its own terminal. On startup it runs the SQL migrations, which create the `submissions` and `form_hourly_counts` tables. This must come before step 3.
   ```bash
   make api           # go run ./cmd/api
   ```
3. **Register the Debezium connector.** Debezium can only capture a table that exists, so the script stops with a message if the API has not created it yet. It also creates the Kafka topic. Safe to run again.
   ```bash
   make connector     # bash scripts/register-connector.sh
   ```
4. **Submit the Flink job.** The script runs `flink/sql/form_hourly_counts.sql` through Flink's `sql-client`, and does nothing if the job is already running. The job shows up in the Flink UI at http://localhost:8081.
   ```bash
   make flink-job     # bash scripts/submit-flink-job.sh
   ```
5. **Run the load test.** 100,000 requests, of which 20,000 are repeats.
   ```bash
   make loadtest      # go run ./cmd/loadtest
   ```
6. **Verify the live counts.** Compares `form_hourly_counts` with counts computed straight from `submissions`. Flink is a few seconds behind the API, so right after a load test give it time: `bash scripts/verify.sh 60` retries for up to 60 seconds.
   ```bash
   make verify        # bash scripts/verify.sh
   ```

Extras:

```bash
make counts        # bash scripts/watch-counts.sh   live view of the counts; run it in a second terminal during the load test
make crash-demo    # bash scripts/crash-demo.sh     kill Flink's taskmanager during a load test, then verify
make reset         # bash scripts/reset.sh          wipe all data and start again, empty
make down          # docker compose down            stop the containers, keep the data
```

After `make reset`, stop and start the API again (step 2), then repeat steps 3 and 4. Migrations only run when the API starts, and the reset removed the tables, the connector and the Flink job.

After `make down` and `make up`, run `make flink-job` again. The data, the topic and the connector are kept in volumes, but this Flink setup does not remember its jobs across a jobmanager restart. The new job reads the topic from the start and arrives at the same counts.

## The API

Settings come from environment variables:

| Variable | Default |
| --- | --- |
| `ADDR` | `:8080` |
| `DATABASE_URL` | `postgres://app:app@localhost:5433/submissions?sslmode=disable` |

`GET /healthz` returns `200 {"status":"ok"}`. The scripts use it to check the API is up.

### POST /submissions

```bash
curl -i -X POST http://localhost:8080/submissions \
  -H 'Content-Type: application/json' \
  -d '{"form_id":"contact-form","idempotency_key":"abc-123","email":"user@example.com","data":{"name":"John","message":"Hello"}}'
```

First time: `201 Created`, with the stored row.

```json
{
  "id": 1,
  "form_id": "contact-form",
  "email": "user@example.com",
  "data": { "name": "John", "message": "Hello" },
  "idempotency_key": "abc-123",
  "created_at": "2026-12-15T08:30:00.123456Z"
}
```

Send the same request again: `200 OK`, with the same row (same `id`, same `created_at`). Nothing new is stored.

Invalid input: `400 Bad Request` with a JSON error.

```bash
curl -i -X POST http://localhost:8080/submissions \
  -H 'Content-Type: application/json' \
  -d '{"form_id":"contact-form","idempotency_key":"abc-124","email":"not-an-email"}'
```

```json
{ "error": "email is invalid" }
```

| Rule | Error message |
| --- | --- |
| Body must be valid JSON | `request body must be valid JSON` |
| `form_id` must not be empty | `form_id is required` |
| `email` must be a valid address (Go's `net/mail`, bare address only) | `email is invalid` |
| `idempotency_key` must not be empty | `idempotency_key is required` |
| `data`, if sent, must be a JSON object. It defaults to `{}` | `data must be a JSON object` |

The body is capped at 1 MB (`413` above that).

### GET /forms/{form_id}/submissions?page=N

```bash
curl 'http://localhost:8080/forms/contact-form/submissions?page=1'
```

```json
{
  "items": [
    {
      "id": 1,
      "form_id": "contact-form",
      "email": "user@example.com",
      "data": { "name": "John", "message": "Hello" },
      "idempotency_key": "abc-123",
      "created_at": "2026-12-15T08:30:00.123456Z"
    }
  ],
  "page": 1,
  "per_page": 10,
  "total": 1
}
```

- 10 per page, newest first. The order is `created_at DESC, id DESC`: `id` breaks ties, so a row never appears on two pages when timestamps are equal.
- `page` defaults to 1. A page that is not a whole number of 1 or more returns `400`.
- `total` is the number of submissions for that form. A form with none returns `"items": []` and `"total": 0`.
- The index `(form_id, created_at DESC, id DESC)` matches this query exactly.

## How duplicates are blocked

The database decides, not the Go code.

```sql
INSERT INTO submissions (form_id, email, data, idempotency_key)
VALUES ($1, $2, $3, $4)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING id, form_id, email, data, idempotency_key, created_at;
```

- `idempotency_key` has a `UNIQUE` constraint. Only one row per key can ever exist.
- If the insert returns a row, it was new: the API answers `201`.
- If it returns no row, the key already exists: the API selects the existing row and answers `200`.
- **Why it is safe when two identical requests arrive at the same moment:** both try the insert, and the unique index lets only one win. The second one waits until the first commits, then sees the conflict and returns no row. By then the first row is visible, so the `SELECT` finds it. There is no gap in which both could insert.
- **Why not "SELECT first, INSERT if missing" in Go:** two requests could both see "missing" and both insert. That check has a gap; the constraint does not.
- **Why `idempotency_key` is required:** in a `UNIQUE` index, two `NULL`s do not collide. Requests without a key could never be recognised as repeats, so they are rejected with `400`.

## Load test

`cmd/loadtest` sends 100,000 `POST /submissions` requests:

- 80,000 unique submissions, spread over 20 forms (`form-01` to `form-20`).
- 20,000 repeats: exact copies of earlier requests, with the same `idempotency_key`, like a client retrying.
- All 100,000 are shuffled, so repeats are mixed in and some arrive at the same moment as their original. That exercises the race described above.
- 200 workers share one `http.Client` that keeps 200 idle connections, so each worker reuses its connection.
- Keys start with a random id per run, so the test can be run again without wiping the table.

Flags, with their defaults: `-url http://localhost:8080`, `-db` (the same default as `DATABASE_URL`), `-total 100000`, `-dupes 20000`, `-workers 200`, `-forms 20`.

It prints `PASS` only when all three hold, and exits with code 1 otherwise:

1. Stored (`201`) is exactly 80,000.
2. Errors is 0.
3. The table grew by exactly 80,000 rows (`count(*)` before and after the run). On an empty table that means `SELECT count(*) FROM submissions` is 80,000.

### Results

| Metric | Result |
| --- | --- |
| Requests sent | 100,000 |
| Stored (`201`) | _fill in_ |
| Duplicates rejected (`200`) | _fill in_ |
| Errors | _fill in_ |
| Elapsed | _fill in_ |
| Throughput | _fill in_ req/s |
| Latency p50 / p95 / p99 | _fill in_ |
| `SELECT count(*) FROM submissions` | _fill in_ (expected 80,000) |

## How the Flink job works

1. **Postgres to Kafka (Debezium).** Postgres runs with `wal_level=logical`. The Debezium connector (`connect/connector.json`) reads the WAL through the built-in `pgoutput` plugin and writes one event per row change in `public.submissions` to the topic `app.public.submissions`. Only rows that were really stored reach the WAL, so rejected duplicates never reach Flink.
2. **One partition, created up front.** `scripts/register-connector.sh` creates the topic with a single partition. Events stay in commit order, and the Flink job can start before the first submission arrives.
3. **Flink source.** `flink/sql/form_hourly_counts.sql` declares a table on that topic with the `debezium-json` format (`schema-include = true`, because Debezium's JSON carries its schema). Only `id`, `form_id` and `created_at` are declared: that is all the count needs, and it keeps Flink's state small.
4. **Reading `created_at`.** Debezium sends a Postgres `timestamp` as a number: microseconds since 1970. Flink cannot parse that as a timestamp, so the job reads it as `BIGINT`, cuts it down to the start of its hour with integer maths (`created_at - MOD(created_at, 3600000000)`), and converts the result to a timestamp. Flink's time zone is set to UTC, the same as the database, so the hour buckets match `date_trunc('hour', created_at)` in Postgres.
5. **Continuous count.** The query is a plain `GROUP BY form_id, hour`, not a time window. A bucket never closes: its count is updated on every event, and a late or replayed row still lands in the right hour.
6. **Sink.** The result table is `form_hourly_counts` in Postgres, through Flink's JDBC connector. It declares `PRIMARY KEY (form_id, hour)`, so Flink writes with `INSERT ... ON CONFLICT (form_id, hour) DO UPDATE`: an upsert. Each bucket is one row that is overwritten with the newest count.

```sql
INSERT INTO form_hourly_counts
SELECT form_id, `hour`, COUNT(*) AS submissions
FROM (
  SELECT form_id,
         CAST(TO_TIMESTAMP_LTZ((created_at - MOD(created_at, 3600000000)) / 1000, 3)
              AS TIMESTAMP(3)) AS `hour`
  FROM submissions
)
GROUP BY form_id, `hour`;
```

To see it working, run `make counts` in one terminal and `make loadtest` in another: the counts climb while the load test runs. `make verify` then checks them against the source table.

## Crash recovery

The question is: after Flink crashes and restarts, how are counts neither lost nor counted twice?

**(a) A checkpoint saves the counts and the Kafka position together.** Every 10 seconds Flink takes a checkpoint in `EXACTLY_ONCE` mode. One checkpoint holds the running counts and the Kafka offsets the job had read up to, as one consistent snapshot: the counts in it are exactly the counts of the events before those offsets. Checkpoints are written to a Docker volume (`flink-checkpoints`) that both Flink containers mount, so they survive a container being killed.

**(b) After a crash, Flink restores both and reads on from there.** The counts go back to the last checkpoint, and the Kafka source continues from the offsets saved in that same checkpoint. Events after the checkpoint are read again and counted again, on top of counts that do not include them yet. So inside Flink nothing is lost and nothing is counted twice. Kafka keeps the events, which is what makes reading them again possible.

**(c) The sink is at-least-once, and the upsert makes that harmless.** Flink's JDBC sink is not transactional. Counts written to Postgres after the last checkpoint are written again during the replay. Because the write is an upsert on `(form_id, hour)`, writing again just overwrites the row with the correct value. It never adds to it. During recovery a row can briefly show an older count, and it catches up as the replay proceeds.

**(d) Debezium can also resend events.** Debezium is at-least-once too: after its own restart it may send an event it already sent. The Flink source declares `PRIMARY KEY (id)` and sets `table.exec.source.cdc-events-duplicate = true`. Flink then keeps the last row per `id` in state and drops repeats, so a resent event is not counted twice.

In short: **exactly-once state plus an idempotent sink gives exactly-once results.** It is not a two-phase-commit sink, and it does not need to be, because every write is an overwrite keyed on the bucket.

The restart itself is configured in `docker-compose.yml`: restart strategy `fixed-delay`, 60 attempts, 5 seconds apart.

### Crash demo

`make crash-demo` (`bash scripts/crash-demo.sh`) needs the API and the Flink job running. It:

1. Waits until the job has at least one completed checkpoint.
2. Starts the load test in the background.
3. After about 40,000 new rows (roughly halfway), kills the taskmanager with `docker kill`. The load test keeps running and Kafka keeps the events.
4. Leaves the taskmanager dead for 15 seconds, then starts it again.
5. Prints the load test result, and which checkpoint the job was restored from.
6. Runs `scripts/verify.sh 180` and prints `PASS` if `form_hourly_counts` matches `submissions`.

Output from a real run, shortened. The job was restored from the same checkpoint that was the last one completed before the kill:

```
== 3. Kill the taskmanager ==
Last completed checkpoint before the kill: bec9146e/chk-15
Taskmanager killed (SIGKILL). The load test keeps running; Kafka keeps the events.

== 6. Recovery ==
Job is RUNNING again, restored from checkpoint chk-15.

== 7. Compare live counts with the submissions table ==
  submissions stored      : 160001
  submissions counted     : 160001
  (form, hour) buckets    : 21
  mismatched buckets      : 0
MATCH: every (form, hour) count from Flink equals the count in submissions.

PASS: the counts match after the crash. Nothing lost, nothing counted twice.
```

Right after the kill, Flink can still report the job as `RUNNING` for a while. The jobmanager finds a dead taskmanager through missed heartbeats, and the default timeout is 50 seconds.

**Limit of the demo:** it kills the taskmanager, the process that runs the job. The jobmanager stays up, notices the failure and restarts the job from the last checkpoint. Killing the jobmanager would lose the job in this setup, because there is no high-availability configuration. The checkpoint would still be on the volume, but the job would have to be submitted again from it by hand.

## Trade-offs and next steps

- **Offset pagination vs keyset.** `LIMIT 10 OFFSET n` is simple and gives a page number and a total. The database still has to walk past the skipped rows, so deep pages get slower. Keyset pagination ("rows after this `created_at` and `id`") stays fast at any depth, at the cost of no "jump to page N".
- **Debezium instead of publishing to Kafka from the API.** If the API wrote to Postgres and then to Kafka, that would be a dual write: one can succeed and the other fail, and the two would disagree. Here the API makes one commit to Postgres, and the event comes from the WAL. If it is in the table it will reach Kafka, and if it is not, it will not.
- **Global idempotency key.** The key is unique across all forms, as specified. Unique per form, `UNIQUE (form_id, idempotency_key)`, would let two forms use the same key.
- **A reused key with a different body returns the original row with `200`.** Returning `409 Conflict` when the body differs would be stricter.
- **Ids have gaps.** `ON CONFLICT DO NOTHING` still takes a value from the id sequence when it rejects a duplicate, so ids are not consecutive. That is normal Postgres behaviour and nothing relies on it.
- **`timestamp` vs `timestamptz`.** `created_at` is a `timestamp` as specified. That is safe here because the database, the API and Flink all work in UTC. `timestamptz` would be the more robust choice if anything ran in another time zone.
- **Flink's dedup state grows.** The duplicate protection in (d) keeps one small entry per submission, forever. That is fine for this size. At scale it needs a state TTL, or a different design.
- **Single Kafka broker, single partition.** Fine for a demo. One partition gives total order but limits throughput to one Flink reader, and one broker means no redundancy.
- **No jobmanager high availability.** See the limit of the crash demo above.
- **The JDBC sink overwrites, it does not commit with the checkpoint.** A reader of `form_hourly_counts` can see a count step back briefly during recovery. A two-phase-commit sink would hide that, and costs more latency and complexity.
