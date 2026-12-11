#!/usr/bin/env bash
# Stage 7: Kafka -> Spark Structured Streaming.
#   ./scripts/07_stream.sh job                     start the streaming consumer
#   ./scripts/07_stream.sh producer [args]         replay readings into Kafka
#   ./scripts/07_stream.sh reset                   clear stream output + checkpoints
set -euo pipefail
cd "$(dirname "$0")/.."
case "${1:-}" in
  job)      ./scripts/run_stage.sh streaming/stream_job.py ;;
  producer) shift; docker compose exec -T -w /home/jovyan/work spark python streaming/producer.py "$@" ;;
  reset)
    docker compose exec -T namenode hdfs dfs -rm -r -f /aqi/stream/events /aqi/checkpoints/events /aqi/checkpoints/windows
    docker compose exec -T mongodb mongosh aqi --quiet --eval 'db.alerts.drop(); db.stream_windows.drop(); db.stream_metrics.drop()' ;;
  *) echo "usage: $0 job|producer|reset"; exit 1 ;;
esac
