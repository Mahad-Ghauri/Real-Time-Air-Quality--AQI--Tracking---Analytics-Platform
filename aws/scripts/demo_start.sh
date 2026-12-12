#!/usr/bin/env bash
# Start the streaming demo: Managed Flink app + Glue streaming job, then replay readings into Kinesis.
#
#   ./aws/scripts/demo_start.sh                       # replays 2019-11-01..2019-11-03 at --speed 4
#   ./aws/scripts/demo_start.sh --speed 8             # any producer.py argument overrides the default
#   ./aws/scripts/demo_start.sh --no-producer         # only start Flink + Glue streaming
#
# !!! Flink and the Glue streaming job bill PER HOUR while running. Run demo_stop.sh after the demo. !!!
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

RUN_PRODUCER=true
PRODUCER_ARGS=()
for a in "$@"; do
  if [[ "$a" == "--no-producer" ]]; then RUN_PRODUCER=false; else PRODUCER_ARGS+=("$a"); fi
done

require_cmd aws
require_login
stack_exists "$STREAMING_STACK" || die "stack $STREAMING_STACK is not deployed; run aws/scripts/deploy.sh first"

WARNING=("Managed Flink (2 KPU x 0.138 = ~0.28 USD/hour) and the Glue streaming"
         "job (G.025X x2 = 0.5 DPU x 0.44 = ~0.22 USD/hour) now BILL PER HOUR."
         "Stop them as soon as the demo is over:   ./aws/scripts/demo_stop.sh"
         "Check what is running any time:         ./aws/scripts/cost_check.sh")
banner "${WARNING[@]}"

step "Managed Flink $FLINK_APP"
FS="$(flink_status)"
case "$FS" in
  RUNNING) ok "already RUNNING" ;;
  STARTING|UPDATING|AUTOSCALING) log "status $FS"; wait_flink RUNNING ;;
  READY)
    # Snapshots are disabled for this app, so there is nothing to restore from.
    awsr kinesisanalyticsv2 start-application --application-name "$FLINK_APP" \
      --run-configuration '{"ApplicationRestoreConfiguration":{"ApplicationRestoreType":"SKIP_RESTORE_FROM_SNAPSHOT"}}'
    log "start requested (takes 2-5 minutes)" ;;
  NONE) die "Flink application $FLINK_APP not found" ;;
  *) die "Flink application $FLINK_APP is $FS; wait for it to settle and retry" ;;
esac

step "Glue streaming job $JOB_STREAM"
ACTIVE="$(glue_active_runs "$JOB_STREAM" | head -n1)"
if [[ -n "$ACTIVE" ]]; then
  ok "already has an active run: $ACTIVE"
  GLUE_RUN="$ACTIVE"
else
  GLUE_RUN="$(awsr glue start-job-run --job-name "$JOB_STREAM" --query JobRunId --output text)"
  log "started run $GLUE_RUN"
fi

step "Waiting for both to be RUNNING"
wait_glue_run "$JOB_STREAM" "$GLUE_RUN" RUNNING
[[ "$FS" == "RUNNING" ]] || wait_flink RUNNING

if ! $RUN_PRODUCER; then
  ok "Flink and Glue streaming are running. Start the producer yourself, then run demo_stop.sh."
  exit 0
fi

step "Producer -> Kinesis $STREAM_NAME"
require_cmd uv
FILE="$REPO_ROOT/data/raw/station_hour.csv"
[[ -f "$FILE" ]] || FILE="$REPO_ROOT/data/sample/station_hour.csv"
[[ -f "$FILE" ]] || die "no station_hour.csv in data/raw/ or data/sample/ (run upload_data.sh first)"
log "replaying ${FILE#"$REPO_ROOT"/}"

on_exit() {
  echo
  banner "The producer has stopped, but Flink and Glue streaming are STILL RUNNING" \
         "and billing per hour. When you are done:  ./aws/scripts/demo_stop.sh"
}
trap on_exit EXIT

cd "$REPO_ROOT"
# Defaults first; later arguments override them (argparse keeps the last value).
uv run --with 'boto3[crt]' python aws/producer/producer.py \
  --file "$FILE" --start 2019-11-01 --end 2019-11-03 --speed 4 \
  --stream "$STREAM_NAME" --profile "$PROFILE" --region "$REGION" \
  "${PRODUCER_ARGS[@]+"${PRODUCER_ARGS[@]}"}"
