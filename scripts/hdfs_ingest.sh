#!/usr/bin/env bash
# Runs inside the namenode container. Equivalent of Kinesis Firehose -> S3 Raw (batch path).
set -euo pipefail
FILES="station_hour.csv stations.csv city_hour.csv"

section() { echo; echo "===== $* ====="; }

section "Local raw files (before ingestion)"
for f in $FILES; do
  printf "%-18s %8s bytes  %9s lines (incl. header)\n" "$f" "$(stat -c %s /data-raw/$f)" "$(wc -l < /data-raw/$f)"
done

section "Upload to HDFS /aqi/raw"
for f in $FILES; do
  echo "\$ hdfs dfs -put -f /data-raw/$f /aqi/raw/$f"
  hdfs dfs -put -f "/data-raw/$f" "/aqi/raw/$f"
done

section "hdfs dfs -ls -h /aqi/raw"
hdfs dfs -ls -h /aqi/raw

section "hdfs dfs -du -h /aqi/raw   (size | size x replication | path)"
hdfs dfs -du -h /aqi/raw

section "Record count read back from HDFS (station_hour.csv, excluding header)"
echo "records: $(( $(hdfs dfs -cat /aqi/raw/station_hour.csv | wc -l) - 1 ))"

section "Block size and replication (hdfs dfs -stat)"
hdfs dfs -stat "name=%n  blocksize=%o  replication=%r  size=%b" /aqi/raw/station_hour.csv

section "Block placement: hdfs fsck /aqi/raw/station_hour.csv -files -blocks -locations"
hdfs fsck /aqi/raw/station_hour.csv -files -blocks -locations 2>/dev/null

section "Replication behaviour: lower stations.csv to 1 replica, then restore to 2"
hdfs dfs -setrep -w 1 /aqi/raw/stations.csv
hdfs dfs -stat "replication=%r  %n" /aqi/raw/stations.csv
hdfs dfs -setrep -w 2 /aqi/raw/stations.csv
hdfs dfs -stat "replication=%r  %n" /aqi/raw/stations.csv

section "Cluster report (datanodes)"
hdfs dfsadmin -report | grep -E "^(Live datanodes|Name:|DFS Used:|Configured Capacity)"
