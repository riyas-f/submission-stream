# Every target is one command. Without make, run the command shown under the target.
.DEFAULT_GOAL := help
.PHONY: help up api connector flink-job loadtest verify counts crash-demo reset down

help:
	@echo "Run these in order:"
	@echo "  make up          start Postgres, Kafka, Kafka Connect (Debezium) and Flink"
	@echo "  make api         run the API on :8080 (keep it running; it creates the tables)"
	@echo "  make connector   create the Kafka topic and register the Debezium connector"
	@echo "  make flink-job   submit the Flink SQL job"
	@echo "  make loadtest    send 100,000 requests (80,000 unique + 20,000 repeats)"
	@echo "  make verify      compare form_hourly_counts with the submissions table"
	@echo "Extras:"
	@echo "  make counts      live view of form_hourly_counts"
	@echo "  make crash-demo  kill the Flink taskmanager during a load test, then verify"
	@echo "  make reset       wipe all data and start the stack again, empty"
	@echo "  make down        stop the containers (data is kept)"

up:
	docker compose up -d --build --wait

api:
	go run ./cmd/api

connector:
	bash scripts/register-connector.sh

flink-job:
	bash scripts/submit-flink-job.sh

loadtest:
	go run ./cmd/loadtest

verify:
	bash scripts/verify.sh

counts:
	bash scripts/watch-counts.sh

crash-demo:
	bash scripts/crash-demo.sh

reset:
	bash scripts/reset.sh

down:
	docker compose down
