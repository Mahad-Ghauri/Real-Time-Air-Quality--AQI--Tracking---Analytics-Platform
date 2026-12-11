#!/usr/bin/env bash
# Runs inside the namenode container: data-lake zones (S3 Raw/Curated/Analytical equivalents).
set -euo pipefail
for d in /aqi/raw /aqi/curated /aqi/analytical /aqi/stream /aqi/checkpoints /user/hive/warehouse/aqi.db /tmp; do
  hdfs dfs -mkdir -p "$d"
done
hdfs dfs -chmod 1777 /tmp
hdfs dfs -chmod -R 775 /aqi
hdfs dfs -chmod -R 777 /user/hive/warehouse
hdfs dfs -ls /aqi
