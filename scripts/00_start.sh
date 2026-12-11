#!/usr/bin/env bash
# Start the AQI stack and wait until every service answers.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "==> Building Spark image and starting containers"
docker compose up -d --build

wait_for() {  # wait_for <name> <command...>
  local name=$1; shift
  printf "    waiting for %-10s" "$name"
  for _ in $(seq 1 60); do
    if "$@" >/dev/null 2>&1; then echo " ready"; return 0; fi
    sleep 3; printf "."
  done
  echo " TIMEOUT"; return 1
}

wait_for hdfs     docker compose exec -T namenode hdfs dfsadmin -safemode wait
wait_for datanodes bash -c '[ "$(docker compose exec -T namenode hdfs dfsadmin -report 2>/dev/null | grep -c "^Name:")" -ge 2 ]'
wait_for kafka    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
wait_for mongodb  docker compose exec -T mongodb mongosh --quiet --eval 'db.runCommand({ping:1}).ok'
wait_for hive     docker compose exec -T hive beeline -u jdbc:hive2://localhost:10000 -e 'show databases;'
wait_for jupyter  curl -sf http://127.0.0.1:8888/api

echo "==> Creating HDFS layout and Kafka topics"
docker compose exec -T namenode bash /scripts/hdfs_init.sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic aqi-stream --partitions 3 --replication-factor 1

cat <<MSG

Stack is up:
  HDFS UI     http://localhost:9870
  Jupyter     http://127.0.0.1:8888
  HiveServer2 jdbc:hive2://localhost:10000   (UI http://localhost:10002)
  Kafka       localhost:29092   topic: aqi-stream
  MongoDB     mongodb://localhost:27017
MSG
