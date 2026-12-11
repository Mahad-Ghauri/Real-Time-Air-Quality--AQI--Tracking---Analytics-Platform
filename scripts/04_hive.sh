#!/usr/bin/env bash
# Stage 4 (Hive part): create tables over HDFS, run Q4–Q6, save output as evidence.
set -euo pipefail
cd "$(dirname "$0")/.."
BEELINE=(docker compose exec -T hive beeline -u jdbc:hive2://localhost:10000 --silent=true --outputformat=table)
"${BEELINE[@]}" -f /hive-scripts/01_create_tables.hql | grep -v "^\s*$" | tee evidence/stage4_hive_tables.txt
"${BEELINE[@]}" -f /hive-scripts/02_queries.hql | grep -v "^\s*$" | tee evidence/stage4_hive_queries.txt
