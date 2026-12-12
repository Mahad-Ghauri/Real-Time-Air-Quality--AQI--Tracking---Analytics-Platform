#!/usr/bin/env bash
# Deploy (or update) both CloudFormation stacks and upload the code they run.
#
#   ALERT_EMAIL=you@example.com ./aws/scripts/deploy.sh      or      ./aws/scripts/deploy.sh you@example.com
#
# Order: package Lambda + Flink -> stack aqi-datalake -> upload Glue scripts, Lambda zip,
# Flink zip to the artifacts bucket -> stack aqi-streaming -> push new code to the Lambda
# and Flink app (CloudFormation does not notice a changed object behind the same S3 key).
# Safe to rerun. Creates nothing that bills per hour except the single Kinesis shard;
# Flink and the Glue streaming job stay stopped until demo_start.sh.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

ALERT_EMAIL="${1:-${ALERT_EMAIL:-}}"
[[ -n "$ALERT_EMAIL" ]] || die "Set the alert email: ALERT_EMAIL=you@example.com $0   (or pass it as the first argument)"
[[ "$ALERT_EMAIL" == *@*.* ]] || die "'$ALERT_EMAIL' does not look like an email address"

require_cmd aws zip python3
require_login

DATALAKE_TPL="$AWS_DIR/infra/01-datalake.yaml"
STREAMING_TPL="$AWS_DIR/infra/02-streaming.yaml"
LAMBDA_SRC="$AWS_DIR/lambda/enrich_alert"
ORCH_SRC="$AWS_DIR/lambda/orchestrator"
FLINK_BUILD="$AWS_DIR/flink/build.sh"
FLINK_ZIP="$AWS_DIR/flink/build/aqi-flink.zip"
LAMBDA_KEY="lambda/enrich_alert.zip"
ORCH_KEY="lambda/orchestrator.zip"
FLINK_KEY="flink/aqi-flink.zip"
for f in "$DATALAKE_TPL" "$STREAMING_TPL" "$LAMBDA_SRC/handler.py" "$FLINK_BUILD"; do
  [[ -e "$f" ]] || die "missing $f"
done

step "Identity"
ACCOUNT="$(account_id)"
CALLER_ARN="$(awsr sts get-caller-identity --query Arn --output text)"
log "account $ACCOUNT, region $REGION, caller $CALLER_ARN"

# The Lake Formation admin must be an IAM role/user ARN, not the STS session ARN:
#   arn:aws:sts::<acct>:assumed-role/<RoleName>/<session> -> arn:aws:iam::<acct>:role/<path>/<RoleName>
case "$CALLER_ARN" in
  arn:aws:sts::*:assumed-role/*)
    ROLE_NAME="$(cut -d/ -f2 <<<"$CALLER_ARN")"
    if ! LAKE_ADMIN_ARN="$(awsr iam get-role --role-name "$ROLE_NAME" --query Role.Arn --output text 2>/dev/null)"; then
      LAKE_ADMIN_ARN="arn:aws:iam::${ACCOUNT}:role/${ROLE_NAME}"
      warn "iam:GetRole was denied; assuming role path '/': $LAKE_ADMIN_ARN"
    fi ;;
  arn:aws:iam::*:role/*) LAKE_ADMIN_ARN="$CALLER_ARN" ;;
  arn:aws:iam::*:user/*) die "signed in as an IAM user; sign in with a role (aws login --profile $PROFILE): the Lake Formation admin parameter must be a role ARN" ;;
  *) die "unexpected caller ARN format: $CALLER_ARN" ;;
esac
ok "Lake Formation admin: $LAKE_ADMIN_ARN"

step "Package code"
BUILD_TMP="$(mktemp -d)"
trap 'rm -rf "$BUILD_TMP"' EXIT
LAMBDA_ZIP="$BUILD_TMP/enrich_alert.zip"
( cd "$LAMBDA_SRC" && zip -q -r "$LAMBDA_ZIP" . -x '__pycache__/*' '*/__pycache__/*' '*.pyc' 'test_*.py' 'tests/*' '.DS_Store' )
ok "Lambda zip: $(du -h "$LAMBDA_ZIP" | cut -f1)"
ORCH_ZIP="$BUILD_TMP/orchestrator.zip"
( cd "$ORCH_SRC" && zip -q -r "$ORCH_ZIP" . -x '__pycache__/*' '*/__pycache__/*' '*.pyc' 'test_*.py' 'tests/*' '.DS_Store' )
ok "Orchestrator zip: $(du -h "$ORCH_ZIP" | cut -f1)"
log "building the Flink package (aws/flink/build.sh)..."
bash "$FLINK_BUILD"
[[ -f "$FLINK_ZIP" ]] || die "aws/flink/build.sh did not produce $FLINK_ZIP"
ok "Flink zip: $(du -h "$FLINK_ZIP" | cut -f1)"

TAGS=(Project="$PROJECT" ManagedBy=cloudformation)

step "Stack $DATALAKE_STACK"
DL_PARAMS=(ProjectName="$PROJECT")
if grep -qE '^[[:space:]]+LakeAdminRoleArn:' "$DATALAKE_TPL"; then
  DL_PARAMS+=(LakeAdminRoleArn="$LAKE_ADMIN_ARN")
else
  warn "01-datalake.yaml has no LakeAdminRoleArn parameter; not passing it"
fi
TPL_BYTES="$(wc -c <"$DATALAKE_TPL" | tr -d ' ')"
if (( TPL_BYTES > 51200 )) && ! stack_exists "$DATALAKE_STACK"; then
  die "01-datalake.yaml is $TPL_BYTES bytes (> 51,200 inline limit) and no bucket exists yet to stage it"
fi
DL_S3_ARGS=()
if (( TPL_BYTES > 51200 )); then
  DL_S3_ARGS=(--s3-bucket "$(bucket artifacts)" --s3-prefix cfn-templates)
fi
awsr cloudformation deploy \
  --stack-name "$DATALAKE_STACK" \
  --template-file "$DATALAKE_TPL" \
  --parameter-overrides "${DL_PARAMS[@]}" \
  --capabilities CAPABILITY_NAMED_IAM \
  --no-fail-on-empty-changeset \
  --tags "${TAGS[@]}" \
  "${DL_S3_ARGS[@]+"${DL_S3_ARGS[@]}"}"
ok "$DATALAKE_STACK: $(stack_status "$DATALAKE_STACK")"

ARTIFACTS="$(bucket artifacts)"
bucket_exists "$ARTIFACTS" || die "artifacts bucket $ARTIFACTS not found after deploying $DATALAKE_STACK"

step "Upload code to s3://$ARTIFACTS"
shopt -s nullglob
GLUE_SCRIPTS=("$AWS_DIR"/glue/*.py)
shopt -u nullglob
(( ${#GLUE_SCRIPTS[@]} > 0 )) || die "no Glue scripts in aws/glue/"
for f in "${GLUE_SCRIPTS[@]}"; do
  awsr s3 cp --only-show-errors "$f" "s3://$ARTIFACTS/glue-scripts/$(basename "$f")"
  ok "glue-scripts/$(basename "$f")"
done
awsr s3 cp --only-show-errors "$LAMBDA_ZIP" "s3://$ARTIFACTS/$LAMBDA_KEY" && ok "$LAMBDA_KEY"
awsr s3 cp --only-show-errors "$ORCH_ZIP" "s3://$ARTIFACTS/$ORCH_KEY" && ok "$ORCH_KEY"
awsr s3 cp --only-show-errors "$FLINK_ZIP" "s3://$ARTIFACTS/$FLINK_KEY" && ok "$FLINK_KEY"

step "Stack $STREAMING_STACK"
STREAMING_EXISTED=false
stack_exists "$STREAMING_STACK" && STREAMING_EXISTED=true
awsr cloudformation deploy \
  --stack-name "$STREAMING_STACK" \
  --template-file "$STREAMING_TPL" \
  --parameter-overrides ProjectName="$PROJECT" AlertEmail="$ALERT_EMAIL" \
      LambdaCodeKey="$LAMBDA_KEY" OrchestratorCodeKey="$ORCH_KEY" FlinkCodeKey="$FLINK_KEY" \
  --capabilities CAPABILITY_NAMED_IAM \
  --no-fail-on-empty-changeset \
  --s3-bucket "$ARTIFACTS" --s3-prefix cfn-templates \
  --tags "${TAGS[@]}"
ok "$STREAMING_STACK: $(stack_status "$STREAMING_STACK")"

if $STREAMING_EXISTED; then
  step "Push updated code (stack parameters did not change)"
  awsr lambda update-function-code --function-name "$LAMBDA_NAME" \
    --s3-bucket "$ARTIFACTS" --s3-key "$LAMBDA_KEY" --query 'LastUpdateStatus' --output text >/dev/null
  awsr lambda wait function-updated-v2 --function-name "$LAMBDA_NAME" 2>/dev/null \
    || awsr lambda wait function-updated --function-name "$LAMBDA_NAME"
  ok "Lambda $LAMBDA_NAME code updated"
  awsr lambda update-function-code --function-name "$ORCH_NAME" \
    --s3-bucket "$ARTIFACTS" --s3-key "$ORCH_KEY" --query 'LastUpdateStatus' --output text >/dev/null
  awsr lambda wait function-updated-v2 --function-name "$ORCH_NAME" 2>/dev/null \
    || awsr lambda wait function-updated --function-name "$ORCH_NAME"
  ok "Lambda $ORCH_NAME code updated"

  FS="$(flink_status)"
  if [[ "$FS" == "READY" ]]; then
    VERSION="$(awsr kinesisanalyticsv2 describe-application --application-name "$FLINK_APP" \
                --query 'ApplicationDetail.ApplicationVersionId' --output text)"
    UPDATE="$(python3 - "$ARTIFACTS" "$FLINK_KEY" <<'PY'
import json, sys
print(json.dumps({"ApplicationCodeConfigurationUpdate": {"CodeContentUpdate": {"S3ContentLocationUpdate": {
    "BucketARNUpdate": f"arn:aws:s3:::{sys.argv[1]}", "FileKeyUpdate": sys.argv[2]}}}}))
PY
)"
    awsr kinesisanalyticsv2 update-application --application-name "$FLINK_APP" \
      --current-application-version-id "$VERSION" --application-configuration-update "$UPDATE" >/dev/null
    ok "Flink $FLINK_APP code reloaded from s3://$ARTIFACTS/$FLINK_KEY"
  else
    warn "Flink $FLINK_APP is $FS, not READY: code not reloaded (run demo_stop.sh, then deploy.sh again)"
  fi
  log "Glue jobs read their scripts from S3 on every run, so they already use the new code."
fi

SUB_STATUS="$(awsr sns list-subscriptions-by-topic \
  --topic-arn "$(stack_export "$STREAMING_STACK" "${PROJECT}-AlertsTopicArn")" \
  --query "Subscriptions[?Endpoint=='$ALERT_EMAIL'].SubscriptionArn | [0]" --output text 2>/dev/null || echo unknown)"

step "Done"
ok "Both stacks deployed in $REGION."
if [[ "$SUB_STATUS" == "PendingConfirmation" || "$SUB_STATUS" == "unknown" || "$SUB_STATUS" == "None" ]]; then
  banner "ACTION NEEDED: open the email from AWS Notifications sent to" \
         "  $ALERT_EMAIL" \
         "and click 'Confirm subscription', or no alert emails will arrive."
else
  ok "SNS subscription for $ALERT_EMAIL is confirmed."
fi
cat <<MSG

Next: ./aws/scripts/upload_data.sh  then  ./aws/scripts/run_batch.sh
Check costs any time: ./aws/scripts/cost_check.sh
MSG
