#!/usr/bin/env bash
# Full clean slate: removes every container and every volume, then starts the
# stack again, empty.
#
# Why a full wipe instead of TRUNCATE: Debezium does not forward TRUNCATE by
# default, so the old counts would stay in form_hourly_counts, and Kafka and
# the Flink checkpoints would still hold the old events and state.
#
# Usage: bash scripts/reset.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

cat <<'EOF'
This deletes everything the stack has stored:
  - Postgres data: submissions, form_hourly_counts, the replication slot   (volume pgdata)
  - Kafka topics, and the Debezium connector with its offsets              (volume kafka-data)
  - Flink checkpoints, and the running Flink job                           (volume flink-checkpoints)

Starting in 3 seconds. Press Ctrl+C to cancel.
EOF
sleep 3

docker compose down -v --remove-orphans
docker compose up -d --build --wait

cat <<'EOF'

The stack is up and empty. Next steps, in this order:
  1. Restart the API:        make api          (go run ./cmd/api)
     Migrations only run when the API starts, so a running API must be
     stopped and started again to recreate the tables.
  2. Register the connector: make connector    (bash scripts/register-connector.sh)
  3. Submit the Flink job:   make flink-job    (bash scripts/submit-flink-job.sh)
EOF
