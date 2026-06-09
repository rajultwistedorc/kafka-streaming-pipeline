#!/usr/bin/env bash
set -euo pipefail
GROUP="${1:-event-consumer-group}"
docker compose exec kafka kafka-consumer-groups \
  --bootstrap-server kafka:29092 \
  --describe --group "$GROUP"
