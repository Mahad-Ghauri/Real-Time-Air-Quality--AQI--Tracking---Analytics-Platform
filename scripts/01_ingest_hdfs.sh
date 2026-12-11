#!/usr/bin/env bash
# Stage 2: load the raw dataset into HDFS and save evidence (size, records, blocks, replication).
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose exec -T namenode bash /scripts/hdfs_ingest.sh | tee evidence/stage2_hdfs_ingestion.txt
echo "Evidence saved to evidence/stage2_hdfs_ingestion.txt"
