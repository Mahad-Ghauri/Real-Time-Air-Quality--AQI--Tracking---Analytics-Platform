#!/usr/bin/env bash
# Stop everything that bills per hour in the streaming demo, then catalog the stream output.
#   1. stop Managed Flink aqi-window-analytics (graceful, --no-force)
#   2. stop every active run of the Glue streaming job aqi-stream-etl
#   3. run crawlers aqi-crawl-raw-stream + aqi-crawl-stream-out so Athena/Grafana see the new data
#
#   ./aws/scripts/demo_stop.sh             # all three steps
#   ./aws/scripts/demo_stop.sh --no-crawl  # skip step 3 (used by teardown.sh)
#   ./aws/scripts/demo_stop.sh --no-wait   # stop Flink at once, even if window files are still pending
#
# Flink's filesystem sink only publishes a window file at the first checkpoint (every 60 s) after
# the file rolls (1 min). Stopping earlier loses those windows, so by default this script waits
# (up to FLINK_FLUSH_MAX seconds, default 240) until no unpublished part file is newer than the
# newest published one.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

CRAWL=true
WAIT_FLUSH=true
for a in "$@"; do
  case "$a" in
    --no-crawl) CRAWL=false ;;
    --no-wait)  WAIT_FLUSH=false ;;
    *) die "unknown option $a (use --no-crawl / --no-wait)" ;;
  esac
done
FLINK_FLUSH_MAX="${FLINK_FLUSH_MAX:-240}"

# Prints "published pending": published = part files Flink has committed; pending = in-progress
# objects (names starting with "_" or ".") newer than the newest committed file.
flink_window_files() {
  awsr s3api list-objects-v2 --bucket "$(bucket analytical)" --prefix stream/windows/ \
    --query 'Contents[].[Key,LastModified]' --output json 2>/dev/null | python3 -c '
import json, sys, os
rows = json.load(sys.stdin) or []
pub = [m for k, m in rows if not os.path.basename(k).startswith(("_", "."))]
newest = max(pub) if pub else ""
pending = [m for k, m in rows if os.path.basename(k).startswith(("_", ".")) and m > newest]
print(len(pub), len(pending))'
}

require_cmd aws
require_login

if ! stack_exists "$STREAMING_STACK"; then
  ok "stack $STREAMING_STACK does not exist: nothing is running."
  exit 0
fi

step "Managed Flink $FLINK_APP"
FS="$(flink_status)"
case "$FS" in
  RUNNING|STARTING|AUTOSCALING|UPDATING)
    # STARTING/UPDATING cannot be stopped yet; wait for RUNNING first.
    [[ "$FS" == "RUNNING" ]] || wait_flink RUNNING 900 || true
    if $WAIT_FLUSH && [[ "$(flink_status)" == "RUNNING" ]]; then
      log "waiting for Flink to publish its window files (max ${FLINK_FLUSH_MAX}s; --no-wait skips)..."
      waited=0
      while :; do
        read -r PUB PEND <<<"$(flink_window_files)"
        if (( waited >= 90 )) && (( PEND == 0 )); then ok "window files published: $PUB"; break; fi
        if (( waited >= FLINK_FLUSH_MAX )); then warn "still $PEND unpublished part file(s) after ${waited}s; stopping anyway"; break; fi
        sleep 20; waited=$((waited + 20))
      done
    fi
    log "stopping (status $(flink_status))..."
    if ! awsr kinesisanalyticsv2 stop-application --application-name "$FLINK_APP" --no-force; then
      warn "graceful stop refused; forcing"
      awsr kinesisanalyticsv2 stop-application --application-name "$FLINK_APP" --force
    fi
    wait_flink READY 900 ;;
  STOPPING|FORCE_STOPPING) wait_flink READY 900 ;;
  READY) ok "already stopped (READY)" ;;
  NONE) warn "application not found" ;;
  *) warn "unexpected status $FS; check the console" ;;
esac

step "Glue streaming job $JOB_STREAM"
RUNS=()
while IFS= read -r r; do [[ -n "$r" ]] && RUNS+=("$r"); done < <(glue_active_runs "$JOB_STREAM")
if (( ${#RUNS[@]} == 0 )); then
  ok "no active runs"
else
  log "stopping ${#RUNS[@]} run(s): ${RUNS[*]}"
  awsr glue batch-stop-job-run --job-name "$JOB_STREAM" --job-run-ids "${RUNS[@]}" \
    --query 'Errors' --output text
  waited=0
  while [[ -n "$(glue_active_runs "$JOB_STREAM")" ]]; do
    (( waited >= 600 )) && die "Glue runs still active after 10 minutes; check the console"
    (( waited % 60 == 0 )) && log "waiting for the runs to stop..."
    sleep 15; waited=$((waited + 15))
  done
  ok "all runs stopped"
fi

if $CRAWL; then
  step "Stream crawlers"
  for c in "${CRAWLERS_STREAM[@]}"; do start_crawler "$c"; done
  CRAWL_FAIL=0
  for c in "${CRAWLERS_STREAM[@]}"; do wait_crawler "$c" || CRAWL_FAIL=1; done
  awsr glue get-tables --database-name "$GLUE_DB" \
    --query 'TableList[].{table:Name,updated:UpdateTime}' --output table
  (( CRAWL_FAIL == 0 )) || warn "a crawler failed (often: no stream data written yet)"
fi

step "Status"
printf '  %-28s %s\n' "Flink $FLINK_APP" "$(flink_status)"
printf '  %-28s %s\n' "Glue $JOB_STREAM active runs" "$(glue_active_runs "$JOB_STREAM" | wc -l | tr -d ' ')"
ok "Nothing hourly-billed is running except the Kinesis shard (and the stack itself)."
echo "To remove everything: ./aws/scripts/teardown.sh"
