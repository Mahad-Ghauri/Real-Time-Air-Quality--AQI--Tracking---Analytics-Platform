#!/usr/bin/env bash
# Run the whole batch pipeline from raw CSV to dashboard, in order.
set -euo pipefail
cd "$(dirname "$0")/.."
step() { echo; echo "################ $* ################"; }

step "Stage 0: start the stack";             ./scripts/00_start.sh
step "Stage 2: ingest raw data into HDFS";   ./scripts/01_ingest_hdfs.sh
step "Stage 3: Spark preparation";           ./scripts/run_stage.sh pipeline/stage3_prepare.py
step "Stage 4a: Spark SQL queries Q1-Q3";    ./scripts/run_stage.sh pipeline/stage4_spark_sql.py
step "Stage 4b: Hive tables + queries Q4-Q6"; ./scripts/04_hive.sh
step "Stage 5: MongoDB load + queries";      ./scripts/run_stage.sh pipeline/stage5_mongodb.py
step "Stage 6: MLlib models";                ./scripts/run_stage.sh pipeline/stage6_mllib.py
step "Stage 8: dashboard";                   docker compose --profile dashboard up -d dashboard

cat <<MSG

Batch pipeline complete. Dashboard: http://127.0.0.1:8050
Stage 7 (streaming) is live, run it in two terminals:
  ./scripts/07_stream.sh job        # Spark Structured Streaming consumer
  ./scripts/07_stream.sh producer   # Kafka producer replaying readings
MSG
