#!/usr/bin/env bash
set -euo pipefail
EVENT_COUNT="${1:-50}"
docker compose run --rm -e EVENT_COUNT="$EVENT_COUNT" producer
