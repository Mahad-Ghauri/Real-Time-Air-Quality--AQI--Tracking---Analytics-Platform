#!/usr/bin/env bash
# Run the batch pipeline on AWS and save the evidence:
#   Glue aqi-etl-clean -> Glue aqi-etl-aggregate -> crawlers aqi-crawl-curated + aqi-crawl-analytical
#   -> every query in aws/athena/queries.sql (split on the "-- Q<n>:" markers) in aqi-workgroup.
# Writes evidence/aws/glue_<job>.json, crawler_<name>.json, athena_Q<n>.csv, athena_summary.txt.
# Cost: two short Glue batch runs (G.1X x 2, 15-minute timeout) and a few cents of Athena scan.
#   --queries-only   skip the Glue jobs and crawlers; only rerun the Athena queries
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

require_cmd aws python3
require_login
stack_exists "$DATALAKE_STACK" || die "stack $DATALAKE_STACK is not deployed; run aws/scripts/deploy.sh first"
QUERIES="$AWS_DIR/athena/queries.sql"
[[ -f "$QUERIES" ]] || die "missing $QUERIES"
mkdir -p "$EVIDENCE_DIR"

run_job() {
  local job="$1" run
  step "Glue job $job"
  run="$(awsr glue start-job-run --job-name "$job" --query JobRunId --output text)"
  log "started run $run"
  local rc=0
  wait_glue_run "$job" "$run" || rc=$?
  awsr glue get-job-run --job-name "$job" --run-id "$run" --output json >"$EVIDENCE_DIR/glue_${job}.json"
  log "run details saved to evidence/aws/glue_${job}.json"
  [[ $rc -eq 0 ]] || die "$job failed; logs: CloudWatch log group /aws-glue/jobs/error (stream $run)"
  awsr glue get-job-run --job-name "$job" --run-id "$run" \
    --query 'JobRun.{state:JobRunState,seconds:ExecutionTime,dpu_seconds:DPUSeconds,workers:NumberOfWorkers,type:WorkerType}' \
    --output table
}

if [[ "${1:-}" != "--queries-only" ]]; then
  run_job "$JOB_CLEAN"
  run_job "$JOB_AGGREGATE"

  step "Crawlers"
  for c in "${CRAWLERS_BATCH[@]}"; do start_crawler "$c"; done
  for c in "${CRAWLERS_BATCH[@]}"; do
    wait_crawler "$c"
    awsr glue get-crawler --name "$c" --output json >"$EVIDENCE_DIR/crawler_${c}.json"
  done
  log "tables in $GLUE_DB:"
  awsr glue get-tables --database-name "$GLUE_DB" \
    --query 'TableList[].{table:Name,location:StorageDescriptor.Location}' --output table
fi

step "Athena queries ($WORKGROUP)"
QDIR="$(mktemp -d)"
trap 'rm -rf "$QDIR"' EXIT
# Split queries.sql into Q<n>.sql files, one per "-- Q<n>: <title>" marker.
python3 - "$QUERIES" "$QDIR" <<'PY'
import re, sys, pathlib
text = pathlib.Path(sys.argv[1]).read_text()
out = pathlib.Path(sys.argv[2])
parts = re.split(r"(?m)^--\s*(Q\d+)\s*:\s*(.*)$", text)
if len(parts) < 4:
    sys.exit("no '-- Q<n>: <title>' markers found in queries.sql")
for i in range(1, len(parts), 3):
    qid, title, body = parts[i], parts[i + 1].strip(), parts[i + 2].strip()
    body = re.sub(r";\s*$", "", body)           # Athena runs one statement, no trailing ';'
    (out / f"{qid}.sql").write_text(body + "\n")
    (out / f"{qid}.title").write_text(title + "\n")
PY

SUMMARY="$EVIDENCE_DIR/athena_summary.txt"
echo "Athena run $(date -u +%Y-%m-%dT%H:%M:%SZ), workgroup $WORKGROUP, database $GLUE_DB" >"$SUMMARY"
FAILED=0
QNUMS=()
while IFS= read -r n; do QNUMS+=("$n"); done < <(find "$QDIR" -name "Q*.sql" -exec basename {} .sql \; | sed "s/^Q//" | sort -n)
for n in "${QNUMS[@]}"; do
  q="Q$n"
  sqlf="$QDIR/$q.sql"
  title="$(cat "$QDIR/$q.title")"
  log "$q: $title"
  qexec="$(awsr athena start-query-execution --work-group "$WORKGROUP" \
            --query-execution-context Database="$GLUE_DB",Catalog=AwsDataCatalog \
            --query-string "$(cat "$sqlf")" --query QueryExecutionId --output text)"
  while true; do
    state="$(awsr athena get-query-execution --query-execution-id "$qexec" \
              --query 'QueryExecution.Status.State' --output text)"
    [[ "$state" == "QUEUED" || "$state" == "RUNNING" ]] || break
    sleep 2
  done
  if [[ "$state" != "SUCCEEDED" ]]; then
    reason="$(awsr athena get-query-execution --query-execution-id "$qexec" \
               --query 'QueryExecution.Status.StateChangeReason' --output text)"
    err "$q $state: $reason"
    echo "$q | $title | $state | $reason" >>"$SUMMARY"
    FAILED=$((FAILED + 1))
    continue
  fi
  read -r out_loc scanned ms < <(awsr athena get-query-execution --query-execution-id "$qexec" \
    --query 'QueryExecution.[ResultConfiguration.OutputLocation,Statistics.DataScannedInBytes,Statistics.TotalExecutionTimeInMillis]' \
    --output text)
  awsr s3 cp --only-show-errors "$out_loc" "$EVIDENCE_DIR/athena_${q}.csv"
  rows=$(( $(wc -l <"$EVIDENCE_DIR/athena_${q}.csv") - 1 ))
  ok "$q: $rows rows, scanned $scanned bytes in ${ms} ms -> evidence/aws/athena_${q}.csv"
  echo "$q | $title | SUCCEEDED | rows=$rows | scanned_bytes=$scanned | ms=$ms | id=$qexec" >>"$SUMMARY"
  head -n 6 "$EVIDENCE_DIR/athena_${q}.csv" | sed 's/^/    /'
done

step "Done"
cat "$SUMMARY"
(( FAILED == 0 )) || die "$FAILED Athena queries failed (see above)"
ok "Batch pipeline complete. Evidence in evidence/aws/."
echo "Next: ./aws/grafana/start.sh (dashboards)  and  ./aws/scripts/demo_start.sh (streaming demo)"
