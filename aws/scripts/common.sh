#!/usr/bin/env bash
# Shared settings and helpers for the AQI AWS scripts. Source it, do not run it:
#   source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
#
# Names come from aws/ARCHITECTURE.md. Bucket names and other per-account values are read
# at runtime from the CloudFormation stacks (by export name), never hardcoded.
# shellcheck disable=SC2034  # variables here are used by the scripts that source this file

set -euo pipefail

PROFILE="${AWS_PROFILE_NAME:-aqi}"
REGION="ap-southeast-2"
PROJECT="aqi"

SCRIPTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
AWS_DIR="$(cd "$SCRIPTS_DIR/.." && pwd)"
REPO_ROOT="$(cd "$AWS_DIR/.." && pwd)"
EVIDENCE_DIR="$REPO_ROOT/evidence/aws"

DATALAKE_STACK="${PROJECT}-datalake"
STREAMING_STACK="${PROJECT}-streaming"

# Fixed resource names (contract).
GLUE_DB="${PROJECT}_lake"
WORKGROUP="${PROJECT}-workgroup"
STREAM_NAME="${PROJECT}-stream"
FIREHOSE_NAME="${PROJECT}-raw-firehose"
LAMBDA_NAME="${PROJECT}-enrich-alert"
ORCH_NAME="${PROJECT}-orchestrator"
TOPIC_NAME="${PROJECT}-alerts"
FLINK_APP="${PROJECT}-window-analytics"
JOB_CLEAN="${PROJECT}-etl-clean"
JOB_AGGREGATE="${PROJECT}-etl-aggregate"
JOB_STREAM="${PROJECT}-stream-etl"
CRAWLERS_BATCH=("${PROJECT}-crawl-curated" "${PROJECT}-crawl-analytical")
CRAWLERS_STREAM=("${PROJECT}-crawl-raw-stream" "${PROJECT}-crawl-stream-out")
BUDGETS=("${PROJECT}-usage" "${PROJECT}-card-charges")

# ------------------------------------------------------------------ logging --------------
if [[ -t 1 ]]; then
  C_RESET=$'\033[0m'; C_BOLD=$'\033[1m'; C_RED=$'\033[31m'; C_GREEN=$'\033[32m'
  C_YELLOW=$'\033[33m'; C_BLUE=$'\033[34m'
else
  C_RESET=""; C_BOLD=""; C_RED=""; C_GREEN=""; C_YELLOW=""; C_BLUE=""
fi
log()  { printf '%s[%s]%s %s\n' "$C_BLUE" "$(date +%H:%M:%S)" "$C_RESET" "$*"; }
ok()   { printf '%s[ OK ]%s %s\n' "$C_GREEN" "$C_RESET" "$*"; }
warn() { printf '%s[WARN]%s %s\n' "$C_YELLOW" "$C_RESET" "$*" >&2; }
err()  { printf '%s[FAIL]%s %s\n' "$C_RED" "$C_RESET" "$*" >&2; }
die()  { err "$*"; exit 1; }
step() { printf '\n%s==== %s ====%s\n' "$C_BOLD" "$*" "$C_RESET"; }

banner() {  # big warning box
  local line
  printf '%s%s\n' "$C_RED" "$C_BOLD"
  printf '%s\n' "##########################################################################"
  for line in "$@"; do printf '##  %-68s##\n' "$line"; done
  printf '%s\n' "##########################################################################"
  printf '%s' "$C_RESET"
}

# ------------------------------------------------------------------ aws wrappers ---------
awsr() { aws --profile "$PROFILE" --region "$REGION" "$@"; }        # project Region
awsg() { aws --profile "$PROFILE" --region us-east-1 "$@"; }        # global APIs (Budgets, Free Tier)

require_cmd() {
  local c
  for c in "$@"; do command -v "$c" >/dev/null 2>&1 || die "'$c' is required but not installed"; done
}

require_login() {
  if ! awsr sts get-caller-identity --output json >/dev/null 2>&1; then
    die "No valid AWS credentials for profile '$PROFILE'. Run: aws login --profile $PROFILE"
  fi
}

_ACCOUNT_ID=""
account_id() {
  if [[ -z "$_ACCOUNT_ID" ]]; then
    _ACCOUNT_ID="$(awsr sts get-caller-identity --query Account --output text)"
  fi
  printf '%s\n' "$_ACCOUNT_ID"
}

# ------------------------------------------------------------------ CloudFormation -------
# Prints the stack status, or NONE if the stack does not exist.
stack_status() {
  awsr cloudformation describe-stacks --stack-name "$1" \
    --query 'Stacks[0].StackStatus' --output text 2>/dev/null || echo NONE
}

stack_exists() {
  local s
  s="$(stack_status "$1")"
  [[ "$s" != "NONE" && "$s" != "DELETE_COMPLETE" ]]
}

# stack_export STACK EXPORT_NAME -> value of the stack output that carries that export name.
# Looked up by export name (the contract), so the template's OutputKey spelling does not matter.
stack_export() {
  local v
  v="$(awsr cloudformation describe-stacks --stack-name "$1" \
        --query "Stacks[0].Outputs[?ExportName=='$2'].OutputValue | [0]" --output text 2>/dev/null || true)"
  [[ "$v" == "None" ]] && v=""
  printf '%s\n' "$v"
}

# bucket ZONE (raw|curated|analytical|artifacts): stack export, else the contract's naming rule.
bucket() {
  local zone="$1" export_name v
  case "$zone" in
    raw) export_name="${PROJECT}-RawBucket" ;;
    curated) export_name="${PROJECT}-CuratedBucket" ;;
    analytical) export_name="${PROJECT}-AnalyticalBucket" ;;
    artifacts) export_name="${PROJECT}-ArtifactsBucket" ;;
    *) die "unknown bucket zone: $zone" ;;
  esac
  v="$(stack_export "$DATALAKE_STACK" "$export_name")"
  [[ -n "$v" ]] || v="${PROJECT}-${zone}-$(account_id)"
  printf '%s\n' "$v"
}

all_buckets() { local z; for z in raw curated analytical artifacts; do bucket "$z"; done; }

bucket_exists() { awsr s3api head-bucket --bucket "$1" >/dev/null 2>&1; }

# ------------------------------------------------------------------ waiting helpers ------
# wait_glue_run JOB RUN_ID [TARGET]: TARGET=SUCCEEDED (default, fails on any other terminal
# state) or RUNNING (returns as soon as the run is running). Prints the final state.
wait_glue_run() {
  local job="$1" run="$2" target="${3:-SUCCEEDED}" state msg i=0
  while true; do
    state="$(awsr glue get-job-run --job-name "$job" --run-id "$run" \
              --query 'JobRun.JobRunState' --output text)"
    case "$state" in
      SUCCEEDED) ok "$job run $run: SUCCEEDED"; return 0 ;;
      RUNNING)
        if [[ "$target" == "RUNNING" ]]; then ok "$job run $run: RUNNING"; return 0; fi ;;
      FAILED|ERROR|TIMEOUT|STOPPED|EXPIRED)
        msg="$(awsr glue get-job-run --job-name "$job" --run-id "$run" \
                --query 'JobRun.ErrorMessage' --output text 2>/dev/null || true)"
        err "$job run $run: $state ${msg:+($msg)}"
        return 1 ;;
    esac
    (( i % 4 == 0 )) && log "$job run $run: $state (waiting...)"
    i=$((i + 1))
    sleep 15
  done
}

# start_crawler NAME: starts it unless it is already running.
start_crawler() {
  local name="$1" out
  if out="$(awsr glue start-crawler --name "$name" 2>&1)"; then
    log "crawler $name started"
  elif grep -q CrawlerRunningException <<<"$out"; then
    log "crawler $name is already running"
  else
    err "$out"; return 1
  fi
}

# wait_crawler NAME: waits until READY and checks the last crawl succeeded.
wait_crawler() {
  local name="$1" state last i=0
  while true; do
    state="$(awsr glue get-crawler --name "$name" --query 'Crawler.State' --output text)"
    [[ "$state" == "READY" ]] && break
    (( i % 4 == 0 )) && log "crawler $name: $state (waiting...)"
    i=$((i + 1))
    sleep 15
  done
  last="$(awsr glue get-crawler --name "$name" --query 'Crawler.LastCrawl.Status' --output text)"
  if [[ "$last" == "SUCCEEDED" ]]; then
    ok "crawler $name: READY (last crawl $last)"
  else
    err "crawler $name: last crawl $last: $(awsr glue get-crawler --name "$name" \
          --query 'Crawler.LastCrawl.ErrorMessage' --output text)"
    return 1
  fi
}

# flink_status -> ApplicationStatus (READY, STARTING, RUNNING, STOPPING, ...) or NONE.
flink_status() {
  awsr kinesisanalyticsv2 describe-application --application-name "$FLINK_APP" \
    --query 'ApplicationDetail.ApplicationStatus' --output text 2>/dev/null || echo NONE
}

# wait_flink STATUS [TIMEOUT_SECONDS]
wait_flink() {
  local want="$1" timeout="${2:-900}" waited=0 s
  while true; do
    s="$(flink_status)"
    [[ "$s" == "$want" ]] && { ok "Flink $FLINK_APP: $s"; return 0; }
    if [[ "$want" == "RUNNING" && "$s" == "READY" && $waited -gt 60 ]]; then
      err "Flink $FLINK_APP fell back to READY: the job failed to start (see CloudWatch log group /aws/kinesis-analytics/$FLINK_APP)"
      return 1
    fi
    (( waited >= timeout )) && { err "timed out waiting for Flink $FLINK_APP to be $want (now $s)"; return 1; }
    (( waited % 60 == 0 )) && log "Flink $FLINK_APP: $s (waiting for $want...)"
    sleep 15
    waited=$((waited + 15))
  done
}

# glue_active_runs JOB -> run ids that are STARTING / RUNNING / WAITING, one per line.
glue_active_runs() {
  awsr glue get-job-runs --job-name "$1" --max-results 50 \
    --query "JobRuns[?JobRunState=='RUNNING' || JobRunState=='STARTING' || JobRunState=='WAITING'].Id" \
    --output text 2>/dev/null | tr '\t' '\n' | sed '/^$/d;/^None$/d' || true
}
