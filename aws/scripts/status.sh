#!/usr/bin/env bash
# One-screen status of the AQI AWS build: stacks, storage, catalog, streaming and Grafana.
# Read-only and free (no Cost Explorer calls).
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

require_cmd aws
require_login

row() { printf '  %-30s %s\n' "$1" "$2"; }
# q CMD...: run a read-only call, print its text output or "-" on error.
q() { local v; v="$("$@" 2>/dev/null)" || v="-"; [[ -z "$v" || "$v" == "None" ]] && v="-"; printf '%s' "$v"; }

printf '%sAQI platform on AWS%s  account %s  region %s  profile %s\n' \
  "$C_BOLD" "$C_RESET" "$(account_id)" "$REGION" "$PROFILE"

step "Stacks"
row "$DATALAKE_STACK" "$(stack_status "$DATALAKE_STACK")"
row "$STREAMING_STACK" "$(stack_status "$STREAMING_STACK")"

if stack_exists "$DATALAKE_STACK"; then
  step "S3 zones (objects / size)"
  for z in raw curated analytical artifacts; do
    b="$(bucket "$z")"
    if bucket_exists "$b"; then
      sum="$(awsr s3 ls "s3://$b" --recursive --summarize 2>/dev/null | awk '/Total Objects/{o=$3} /Total Size/{s=$3} END{printf "%d objects, %.1f MB", o, s/1048576}')"
      row "$b" "$sum"
    else
      row "$b" "missing"
    fi
  done

  step "Glue batch + catalog"
  for job in "$JOB_CLEAN" "$JOB_AGGREGATE"; do
    row "job $job" "$(q awsr glue get-job-runs --job-name "$job" --max-results 1 \
      --query 'JobRuns[0].[JobRunState,StartedOn,ExecutionTime]' --output text | tr '\t' ' ')"
  done
  for c in "${CRAWLERS_BATCH[@]}" "${CRAWLERS_STREAM[@]}"; do
    row "crawler $c" "$(q awsr glue get-crawler --name "$c" \
      --query 'Crawler.[State,LastCrawl.Status,LastCrawl.StartTime]' --output text | tr '\t' ' ')"
  done
  row "tables in $GLUE_DB" "$(q awsr glue get-tables --database-name "$GLUE_DB" --query 'TableList[].Name' --output text | tr '\t' ' ')"
  row "Athena workgroup" "$(q awsr athena get-work-group --work-group "$WORKGROUP" \
    --query 'WorkGroup.[State,Configuration.ResultConfiguration.OutputLocation]' --output text | tr '\t' ' ')"
fi

if stack_exists "$STREAMING_STACK"; then
  step "Streaming"
  row "Kinesis $STREAM_NAME" "$(q awsr kinesis describe-stream-summary --stream-name "$STREAM_NAME" \
    --query 'StreamDescriptionSummary.[StreamStatus,OpenShardCount,StreamModeDetails.StreamMode]' --output text | tr '\t' ' ') shard(s)"
  row "Firehose $FIREHOSE_NAME" "$(q awsr firehose describe-delivery-stream --delivery-stream-name "$FIREHOSE_NAME" \
    --query 'DeliveryStreamDescription.DeliveryStreamStatus' --output text)"
  row "Lambda $LAMBDA_NAME" "$(q awsr lambda get-function --function-name "$LAMBDA_NAME" \
    --query 'Configuration.[State,LastModified]' --output text | tr '\t' ' ')"
  row "Lambda Kinesis trigger" "$(q awsr lambda list-event-source-mappings --function-name "$LAMBDA_NAME" \
    --query 'EventSourceMappings[0].State' --output text)"
  row "Lambda $ORCH_NAME" "$(q awsr lambda get-function --function-name "$ORCH_NAME" \
    --query 'Configuration.[State,LastModified]' --output text | tr '\t' ' ')"
  row "EventBridge ${PROJECT}-glue-events" "$(q awsr events describe-rule --name "${PROJECT}-glue-events" \
    --query 'State' --output text)"
  TOPIC="$(stack_export "$STREAMING_STACK" "${PROJECT}-AlertsTopicArn")"
  if [[ -n "$TOPIC" ]]; then
    row "SNS $TOPIC_NAME subscriptions" "$(q awsr sns list-subscriptions-by-topic --topic-arn "$TOPIC" \
      --query 'Subscriptions[].[Protocol,SubscriptionArn]' --output text | awk '{s=$2; if (s ~ /^arn:/) s="Confirmed"; printf "%s:%s ", $1, s}')"
  fi
  FS="$(flink_status)"
  [[ "$FS" == "READY" || "$FS" == "NONE" ]] && hint="" || hint="  ${C_RED}<-- billing hourly${C_RESET}"
  row "Flink $FLINK_APP" "$FS$hint"
  n="$(glue_active_runs "$JOB_STREAM" | wc -l | tr -d ' ')"
  (( n > 0 )) && hint="  ${C_RED}<-- billing hourly${C_RESET}" || hint=""
  row "Glue $JOB_STREAM" "$n active run(s)$hint"
  row "CloudWatch alarms" "$(q awsr cloudwatch describe-alarms --alarm-name-prefix "$PROJECT" \
    --query 'MetricAlarms[].[AlarmName,StateValue]' --output text | awk '{printf "%s=%s ", $1, $2}')"
fi

step "Grafana (local Docker)"
if command -v docker >/dev/null && docker info >/dev/null 2>&1; then
  g="$(docker ps --filter name=aqi-grafana --format '{{.Status}}' 2>/dev/null)"
  row "aqi-grafana" "${g:-not running}${g:+  -> http://localhost:3000}"
else
  row "aqi-grafana" "Docker not running"
fi

if ! stack_exists "$DATALAKE_STACK" && ! stack_exists "$STREAMING_STACK"; then
  echo
  echo "Nothing deployed. Start with: ALERT_EMAIL=you@example.com ./aws/scripts/deploy.sh"
fi
