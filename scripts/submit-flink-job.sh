#!/usr/bin/env bash
# Submits the Flink SQL job through sql-client, unless it is already running.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1 # stop Git Bash on Windows from rewriting container paths

FLINK_URL="${FLINK_URL:-http://localhost:8081}"
JOB_NAME="form-hourly-counts"

# Prints "<job id> <state>" for the job if it is alive, nothing otherwise.
active_job() {
  curl -fsS "$FLINK_URL/jobs/overview" | tr '{' '\n' | grep "\"name\":\"$JOB_NAME\"" |
    sed -n 's/.*"jid":"\([0-9a-f]*\)".*"state":"\([A-Z]*\)".*/\1 \2/p' |
    grep -Ev ' (CANCELED|CANCELLING|FAILED|FINISHED)$' | head -1 || true
}

echo "Waiting for Flink at $FLINK_URL ..."
for i in $(seq 1 60); do
  # the job needs a taskmanager with free slots, not just a jobmanager
  if curl -fsS "$FLINK_URL/overview" 2>/dev/null | grep -q '"taskmanagers":[1-9]'; then break; fi
  if [ "$i" -eq 60 ]; then
    echo "Flink did not come up. Is 'docker compose up -d' running?" >&2
    exit 1
  fi
  sleep 2
done

job="$(active_job)"
if [ -n "$job" ]; then
  echo "Job $JOB_NAME is already there: $job. Not submitting it again."
  exit 0
fi

echo "Submitting flink/sql/form_hourly_counts.sql ..."
output="$(docker compose exec -T jobmanager ./bin/sql-client.sh -f /opt/flink/sql/form_hourly_counts.sql 2>&1 || true)"
# sql-client exits with 0 even when a statement fails, so look at what it printed
if grep -q 'ERROR' <<<"$output"; then
  echo "Flink rejected the SQL:" >&2
  sed -n '/ERROR/,$p' <<<"$output" >&2
  exit 1
fi
grep 'Job ID' <<<"$output" || true

echo "Waiting for the job to run ..."
for i in $(seq 1 30); do
  job="$(active_job)"
  if [[ "$job" == *" RUNNING" ]]; then
    echo "Job is RUNNING: ${job% *}"
    echo "Flink UI: $FLINK_URL"
    exit 0
  fi
  sleep 2
done
echo "The job did not reach RUNNING. Check the Flink UI at $FLINK_URL and 'docker compose logs jobmanager'." >&2
exit 1
