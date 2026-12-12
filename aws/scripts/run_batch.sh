#!/usr/bin/env bash
# Run the batch pipeline on AWS and save the evidence:
#   Glue aqi-etl-clean -> Glue aqi-etl-aggregate -> crawlers aqi-crawl-curated + aqi-crawl-analytical
# When the orchestration Lambda (aqi-orchestrator, stack aqi-streaming) is deployed, this script only
# starts aqi-etl-clean; the Lambda chains the rest from Glue events and the script waits for those runs.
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

# epoch seconds -> run id of the first run of JOB started after it (waits up to 5 minutes).
wait_orchestrated_run() {
  local job="$1" after="$2" i run
  for ((i = 0; i < 20; i++)); do
    run="$(awsr glue get-job-runs --job-name "$job" --max-results 5 --output json | python3 -c '
import json, re, sys, datetime
after = float(sys.argv[1])
runs = [r for r in json.load(sys.stdin)["JobRuns"]
        if datetime.datetime.fromisoformat(re.sub(r"\.\d+", "", str(r["StartedOn"]))).timestamp() >= after]
print(runs[-1]["Id"] if runs else "")' "$after")"
    [[ -n "$run" ]] && { echo "$run"; return 0; }
    sleep 15
  done
  return 1
}

# Wait until crawler NAME has started a crawl after epoch AFTER, then until it is READY.
wait_orchestrated_crawler() {
  local name="$1" after="$2" i started
  for ((i = 0; i < 20; i++)); do
    started="$(awsr glue get-crawler --name "$name" --output json | python3 -c '
import json, re, sys, datetime
c = json.load(sys.stdin)["Crawler"]
after = float(sys.argv[1])
st = (c.get("LastCrawl") or {}).get("StartTime")
running = c["State"] in ("RUNNING", "STOPPING")
done = bool(st) and datetime.datetime.fromisoformat(re.sub(r"\.\d+", "", str(st))).timestamp() >= after
print("yes" if running or done else "")' "$after")"
    [[ -n "$started" ]] && break
    sleep 15
  done
  [[ -n "$started" ]] || { warn "orchestrator did not start $name; starting it here"; start_crawler "$name"; }
  wait_crawler "$name"
}

ORCHESTRATED=false
if awsr lambda get-function --function-name "$ORCH_NAME" >/dev/null 2>&1 && \
   [[ "$(awsr events describe-rule --name "${PROJECT}-glue-events" --query State --output text 2>/dev/null)" == "ENABLED" ]]; then
  ORCHESTRATED=true
fi

run_job() {
  local job="$1" run="${2:-}"
  step "Glue job $job"
  if [[ -z "$run" ]]; then
    run="$(awsr glue start-job-run --job-name "$job" --query JobRunId --output text)"
    log "started run $run"
  else
    log "following run $run (started by $ORCH_NAME)"
  fi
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
  if $ORCHESTRATED; then
    ok "orchestration Lambda $ORCH_NAME is deployed: it chains aggregate + crawlers from Glue events"
    T0="$(date +%s)"
    run_job "$JOB_CLEAN"
    AGG_RUN="$(wait_orchestrated_run "$JOB_AGGREGATE" "$T0")" \
      || die "$ORCH_NAME did not start $JOB_AGGREGATE; see log group /aws/lambda/$ORCH_NAME"
    run_job "$JOB_AGGREGATE" "$AGG_RUN"
    step "Crawlers (started by $ORCH_NAME)"
    for c in "${CRAWLERS_BATCH[@]}"; do
      wait_orchestrated_crawler "$c" "$T0"
      awsr glue get-crawler --name "$c" --output json >"$EVIDENCE_DIR/crawler_${c}.json"
    done
    log "orchestrator log (last 20 lines) -> evidence/aws/orchestrator_log.txt"
    awsr logs tail "/aws/lambda/$ORCH_NAME" --since 1h --format short 2>/dev/null \
      | tail -n 20 | tee "$EVIDENCE_DIR/orchestrator_log.txt" || true
  else
    warn "orchestration Lambda not deployed: running the steps from this script"
    run_job "$JOB_CLEAN"
    run_job "$JOB_AGGREGATE"

    step "Crawlers"
    for c in "${CRAWLERS_BATCH[@]}"; do start_crawler "$c"; done
    for c in "${CRAWLERS_BATCH[@]}"; do
      wait_crawler "$c"
      awsr glue get-crawler --name "$c" --output json >"$EVIDENCE_DIR/crawler_${c}.json"
    done
  fi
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
