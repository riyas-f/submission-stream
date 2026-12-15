#!/usr/bin/env bash
# Creates the Kafka topic and registers the Debezium connector. Safe to run again.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1 # stop Git Bash on Windows from rewriting container paths

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CONNECTOR="submissions-connector"
TOPIC="app.public.submissions"

echo "Waiting for Kafka Connect at $CONNECT_URL ..."
for i in $(seq 1 60); do
  curl -fsS "$CONNECT_URL/connectors" >/dev/null 2>&1 && break
  if [ "$i" -eq 60 ]; then
    echo "Kafka Connect did not come up. Is 'docker compose up -d' running?" >&2
    exit 1
  fi
  sleep 2
done

# Debezium builds its publication from the table, so the table has to exist first.
table="$(docker compose exec -T db psql -U app -d submissions -Atc "select to_regclass('public.submissions')")"
if [ "$table" != "submissions" ]; then
  echo "Table public.submissions does not exist yet. Start the API first: it runs the migrations." >&2
  exit 1
fi

# Create the topic up front with one partition: events stay in commit order,
# and the Flink job can start before the first submission arrives.
if ! out="$(docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 --create --if-not-exists \
  --topic "$TOPIC" --partitions 1 --replication-factor 1 2>&1)"; then
  echo "Creating topic $TOPIC failed:" >&2
  echo "$out" >&2
  exit 1
fi
echo "Topic $TOPIC is ready (1 partition)."

response="$(curl -sS -w '\n%{http_code}' -X POST -H 'Content-Type: application/json' \
  --data @connect/connector.json "$CONNECT_URL/connectors")"
code="${response##*$'\n'}"
case "$code" in
  201) echo "Connector registered." ;;
  409) echo "Connector already registered." ;;
  *)
    echo "Registering the connector failed (HTTP $code):" >&2
    echo "${response%$'\n'*}" >&2
    exit 1
    ;;
esac

echo "Waiting for the connector task to run ..."
for i in $(seq 1 30); do
  # right after registering, the status is not there yet (404), so an empty answer is fine
  status="$(curl -fsS "$CONNECT_URL/connectors/$CONNECTOR/status" 2>/dev/null || true)"
  # the status lists one state for the connector and one for its task
  running="$(grep -o '"state":"RUNNING"' <<<"$status" | wc -l || true)"
  if [ "$running" -ge 2 ]; then
    echo "Connector and task are RUNNING. Changes to public.submissions now flow to topic $TOPIC."
    exit 0
  fi
  if grep -q '"state":"FAILED"' <<<"$status"; then
    echo "Connector failed:" >&2
    echo "$status" >&2
    exit 1
  fi
  sleep 2
done
echo "Connector did not reach RUNNING in time. Last status:" >&2
echo "$status" >&2
exit 1
