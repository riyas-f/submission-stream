#!/usr/bin/env bash
# Live view of the aggregation: prints form_hourly_counts about once a second.
# Run it in a second terminal while the load test is running and watch the
# counts climb. Ctrl+C stops it.
#
# Usage: bash scripts/watch-counts.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

DB_NAME="${DB_NAME:-submissions}"

# First the table, then one summary line comparing it with the source table.
SQL="
\pset footer off
SELECT form_id, hour, submissions
FROM form_hourly_counts
ORDER BY hour DESC, form_id;
\pset tuples_only on
SELECT format('submissions stored: %s   counted by Flink: %s   behind: %s',
              s.n, c.n, s.n - c.n)
FROM (SELECT count(*) AS n FROM submissions) s,
     (SELECT COALESCE(sum(submissions), 0) AS n FROM form_hourly_counts) c;
"

trap 'echo; exit 0' INT

while true; do
  # Query first, then clear, so the screen does not flicker while waiting.
  if ! out="$(docker compose exec -T db psql -U app -d "$DB_NAME" -q <<< "$SQL" 2>&1)"; then
    out="Could not query database '$DB_NAME' (is the stack up and has the API created the tables?)"$'\n'"$out"
  fi
  printf '\033[H\033[2J'
  echo "form_hourly_counts at $(date '+%H:%M:%S')   (refreshes about once a second, Ctrl+C to stop)"
  echo
  echo "$out"
  # The query itself takes about half a second through docker compose exec,
  # so a short pause gives roughly one refresh per second.
  sleep 0.5
done
