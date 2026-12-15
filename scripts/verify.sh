#!/usr/bin/env bash
# Checks that the live counts written by Flink equal the counts computed
# straight from the submissions table.
#
# Usage: bash scripts/verify.sh [wait_seconds]
#   wait_seconds  keep retrying every 2 seconds for this long before giving up.
#                 Flink is a few seconds behind the API, so use this right
#                 after a load test (for example: bash scripts/verify.sh 60).
#
# Exit code: 0 = MATCH, 1 = MISMATCH or no submissions yet, 2 = could not query.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

DB_NAME="${DB_NAME:-submissions}"
WAIT_SECONDS="${1:-0}"

if ! [[ "$WAIT_SECONDS" =~ ^[0-9]+$ ]]; then
  echo "usage: bash scripts/verify.sh [wait_seconds]" >&2
  exit 2
fi

# "expected" is the truth, counted from submissions.
# The FULL OUTER JOIN keeps buckets that exist on only one side, so a bucket
# Flink missed and a bucket Flink invented both show up as mismatches.
# Output: one summary line tagged S, then up to 10 mismatched buckets tagged M.
SQL="
WITH expected AS (
  SELECT form_id, date_trunc('hour', created_at) AS hour, count(*) AS submissions
  FROM submissions
  GROUP BY 1, 2
),
diff AS (
  SELECT COALESCE(e.form_id, a.form_id) AS form_id,
         COALESCE(e.hour, a.hour)       AS hour,
         e.submissions                  AS expected,
         a.submissions                  AS actual
  FROM expected e
  FULL OUTER JOIN form_hourly_counts a
    ON a.form_id = e.form_id AND a.hour = e.hour
),
report AS (
  SELECT 0 AS ord, 'S' AS tag,
         COALESCE(sum(expected), 0)::text AS c1,
         COALESCE(sum(actual), 0)::text   AS c2,
         count(expected)::text            AS c3,
         (count(*) FILTER (WHERE expected IS DISTINCT FROM actual))::text AS c4
  FROM diff
  UNION ALL
  SELECT m.ord, 'M', m.form_id, m.hour::text,
         COALESCE(m.expected::text, '-'), COALESCE(m.actual::text, '-')
  FROM (
    SELECT row_number() OVER (ORDER BY hour, form_id) AS ord, *
    FROM diff
    WHERE expected IS DISTINCT FROM actual
    ORDER BY hour, form_id
    LIMIT 10
  ) m
)
SELECT tag, c1, c2, c3, c4 FROM report ORDER BY ord;
"

TOTAL=0        # rows in submissions
COUNTED=0      # sum(submissions) in form_hourly_counts
BUCKETS=0      # (form, hour) buckets in submissions
MISMATCHED=0   # buckets where the two sides differ
MISMATCH_ROWS=""

# Runs the comparison once and fills the variables above.
run_query() {
  local out tag c1 c2 c3 c4
  if ! out="$(docker compose exec -T db psql -U app -d "$DB_NAME" \
        -v ON_ERROR_STOP=1 -At -F '|' -c "$SQL" 2>&1)"; then
    echo "Could not query database '$DB_NAME'. Is the stack up (make up) and has the API created the tables (make api)?" >&2
    echo "$out" >&2
    exit 2
  fi
  MISMATCH_ROWS=""
  while IFS='|' read -r tag c1 c2 c3 c4; do
    c4="${c4%$'\r'}"
    case "$tag" in
      S) TOTAL="$c1"; COUNTED="$c2"; BUCKETS="$c3"; MISMATCHED="$c4" ;;
      M) MISMATCH_ROWS+="$(printf '    %-24s %-20s %10s %10s' "$c1" "$c2" "$c3" "$c4")"$'\n' ;;
    esac
  done <<< "$out"
}

is_match() {
  [ "$TOTAL" -gt 0 ] && [ "$MISMATCHED" -eq 0 ]
}

run_query
if [ "$WAIT_SECONDS" -gt 0 ]; then
  while ! is_match && [ "$SECONDS" -lt "$WAIT_SECONDS" ]; do
    echo "  waiting for Flink (${SECONDS}s/${WAIT_SECONDS}s): stored=$TOTAL counted=$COUNTED mismatched_buckets=$MISMATCHED"
    sleep 2
    run_query
  done
fi

echo "Comparing form_hourly_counts (written by Flink) with submissions (database: $DB_NAME)"
echo "  submissions stored      : $TOTAL"
echo "  submissions counted     : $COUNTED"
echo "  (form, hour) buckets    : $BUCKETS"
echo "  mismatched buckets      : $MISMATCHED"

if [ "$TOTAL" -eq 0 ] && [ "$MISMATCHED" -eq 0 ]; then
  echo "No submissions yet: nothing to compare. Run the load test first (make loadtest)."
  exit 1
fi

if is_match; then
  echo "MATCH: every (form, hour) count from Flink equals the count in submissions."
  exit 0
fi

echo "  first mismatched buckets ('-' means the bucket is missing on that side):"
printf '    %-24s %-20s %10s %10s\n' "form_id" "hour" "expected" "actual"
printf '%s' "$MISMATCH_ROWS"
echo "MISMATCH: form_hourly_counts differs from submissions."
exit 1
