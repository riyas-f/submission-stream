#!/usr/bin/env bash
# Crash demo: kill the Flink taskmanager in the middle of a load test, start it
# again, and check that the live counts still match the submissions table.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1 # stop Git Bash on Windows from rewriting container paths

API_URL="${API_URL:-http://localhost:8080}"
FLINK_URL="${FLINK_URL:-http://localhost:8081}"
JOB_NAME="form-hourly-counts"
KILL_AFTER="${KILL_AFTER:-40000}"  # kill once this many new rows are stored (about halfway)
DOWN_SECONDS="${DOWN_SECONDS:-15}" # how long the taskmanager stays dead

count_rows() {
  docker compose exec -T db psql -U app -d submissions -Atc "select count(*) from submissions"
}

# Prints "<job id> <state>" for the job if it is alive, nothing otherwise.
active_job() {
  curl -fsS "$FLINK_URL/jobs/overview" | tr '{' '\n' | grep "\"name\":\"$JOB_NAME\"" |
    sed -n 's/.*"jid":"\([0-9a-f]*\)".*"state":"\([A-Z]*\)".*/\1 \2/p' |
    grep -Ev ' (CANCELED|CANCELLING|FAILED|FINISHED)$' | head -1 || true
}

# Small readers for Flink's checkpoint statistics (GET /jobs/<id>/checkpoints).
checkpoint_stats() { curl -fsS "$FLINK_URL/jobs/$JOB_ID/checkpoints" || true; }
last_completed() { checkpoint_stats | sed -n 's/.*"latest":{"completed":{[^}]*"id":\([0-9]*\).*/\1/p'; }
last_restored() { checkpoint_stats | sed -n 's/.*"restored":{[^}]*"id":\([0-9]*\).*/\1/p'; }
restore_count() { checkpoint_stats | sed -n 's/.*"counts":{"restored":\([0-9]*\).*/\1/p'; }

echo "== 1. Checks =="
curl -fsS "$API_URL/healthz" >/dev/null || { echo "API is not running at $API_URL (make api)." >&2; exit 1; }
job="$(active_job)"
[[ "$job" == *" RUNNING" ]] || { echo "Flink job $JOB_NAME is not running (make flink-job)." >&2; exit 1; }
JOB_ID="${job% *}"
echo "API is up. Flink job $JOB_ID is RUNNING."

echo "Waiting for a completed checkpoint, so there is something to restore from ..."
for i in $(seq 1 30); do
  [ -n "$(last_completed)" ] && break
  sleep 2
done
restores_before="$(restore_count)"
restores_before="${restores_before:-0}"

echo
echo "== 2. Start the load test in the background =="
rows_before="$(count_rows)"
log="$(mktemp)"
go run ./cmd/loadtest -url "$API_URL" >"$log" 2>&1 &
loadtest_pid=$!
echo "Rows before: $rows_before. Killing the taskmanager after $KILL_AFTER new rows."

while kill -0 "$loadtest_pid" 2>/dev/null; do
  stored=$(($(count_rows) - rows_before))
  echo "  stored so far: $stored"
  [ "$stored" -ge "$KILL_AFTER" ] && break
  sleep 1
done

echo
echo "== 3. Kill the taskmanager =="
echo "Last completed checkpoint before the kill: ${JOB_ID:0:8}/chk-$(last_completed)"
docker kill "$(docker compose ps -q taskmanager)" >/dev/null
echo "Taskmanager killed (SIGKILL). The load test keeps running; Kafka keeps the events."
sleep "$DOWN_SECONDS"
echo "Job state as the jobmanager sees it: $(active_job)"
echo "(If this still says RUNNING, the jobmanager has not noticed yet: it finds a dead"
echo " taskmanager through missed heartbeats, which can take up to 50 seconds.)"

echo
echo "== 4. Start the taskmanager again =="
docker compose up -d taskmanager

loadtest_rc=0
wait "$loadtest_pid" || loadtest_rc=$?
echo
echo "== 5. Load test result =="
cat "$log"
rm -f "$log"

echo
echo "== 6. Recovery =="
for i in $(seq 1 60); do
  restores="$(restore_count)"
  if [[ "$(active_job)" == *" RUNNING" ]] && [ "${restores:-0}" -gt "$restores_before" ]; then
    echo "Job is RUNNING again, restored from checkpoint chk-$(last_restored)."
    break
  fi
  if [ "$i" -eq 60 ]; then
    echo "The job did not recover in time. State: $(active_job)" >&2
    exit 1
  fi
  sleep 2
done

echo
echo "== 7. Compare live counts with the submissions table =="
verify_rc=0
bash scripts/verify.sh 180 || verify_rc=$?

echo
if [ "$verify_rc" -eq 0 ] && [ "$loadtest_rc" -eq 0 ]; then
  echo "PASS: the counts match after the crash. Nothing lost, nothing counted twice."
else
  echo "FAIL: load test exit code $loadtest_rc, verify exit code $verify_rc."
  exit 1
fi
