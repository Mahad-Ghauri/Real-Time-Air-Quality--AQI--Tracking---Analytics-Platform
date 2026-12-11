#!/usr/bin/env bash
# Stop containers. Data in HDFS/Mongo/Kafka is kept in Docker volumes.
# Use "./scripts/stop.sh --wipe" to delete all data and start fresh.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ "${1:-}" == "--wipe" ]]; then
  docker compose --profile dashboard down -v
else
  docker compose --profile dashboard down
fi
