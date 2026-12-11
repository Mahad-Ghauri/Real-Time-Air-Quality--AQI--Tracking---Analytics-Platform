#!/usr/bin/env bash
# Run one pipeline script inside the Spark container with spark-submit.
# Usage: ./scripts/run_stage.sh pipeline/stage3_prepare.py
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose exec -T -w /home/jovyan/work spark \
  spark-submit --driver-memory 3g "$1" 2>&1 | grep -vE "^\s*$|WARN NativeCodeLoader|Setting default log level|To adjust logging level"
