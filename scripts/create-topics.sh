#!/usr/bin/env bash
set -euo pipefail
BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"

docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists \
  --topic user-events --partitions 3 --replication-factor 1 \
  --config retention.ms=604800000

docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --create --if-not-exists \
  --topic user-event-counts --partitions 3 --replication-factor 1

echo "Topics created"
