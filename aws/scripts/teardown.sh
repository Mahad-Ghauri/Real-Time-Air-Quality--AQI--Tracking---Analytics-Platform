#!/usr/bin/env bash
# Delete EVERYTHING the AQI AWS build created, then check that nothing billable is left.
#
#   ./aws/scripts/teardown.sh          # asks for confirmation
#   ./aws/scripts/teardown.sh --yes    # no prompt
#
# Order: demo_stop.sh (stop Flink + Glue streaming) -> empty the 4 buckets (incl. versions)
# -> delete aqi-streaming -> empty the buckets again (late Firehose/Lambda writes) ->
# delete aqi-datalake -> delete leftover project log groups -> verify.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

YES=false
[[ "${1:-}" == "--yes" || "${1:-}" == "-y" ]] && YES=true

require_cmd aws python3
require_login
ACCOUNT="$(account_id)"

BUCKETS=()   # no mapfile: macOS ships bash 3.2
while IFS= read -r b; do [[ -n "$b" ]] && BUCKETS+=("$b"); done < <(all_buckets)
(( ${#BUCKETS[@]} == 4 )) || die "could not work out the 4 bucket names"

cat <<MSG
This deletes, in account $ACCOUNT / $REGION:
  stacks:  $STREAMING_STACK, $DATALAKE_STACK
  buckets: ${BUCKETS[*]}  (ALL objects, incl. the uploaded dataset and Athena results)
  log groups whose name contains '$PROJECT-' or '/$PROJECT'
Local files (evidence/aws/, data/) are not touched.
MSG
if ! $YES; then
  read -r -p "Type 'delete' to continue: " answer
  [[ "$answer" == "delete" ]] || die "aborted"
fi

step "Stop the streaming demo"
"$SCRIPTS_DIR/demo_stop.sh" --no-crawl

empty_bucket() {
  local b="$1"
  bucket_exists "$b" || { log "bucket $b does not exist"; return 0; }
  log "emptying s3://$b"
  awsr s3 rm "s3://$b" --recursive --only-show-errors
  # Remove object versions and delete markers too (in case versioning was ever enabled).
  local batch
  while true; do
    batch="$(awsr s3api list-object-versions --bucket "$b" --max-items 1000 --output json \
              --query '{Objects: [Versions[].{Key:Key,VersionId:VersionId}, DeleteMarkers[].{Key:Key,VersionId:VersionId}][] }' \
              2>/dev/null || echo '{"Objects": []}')"
    batch="$(python3 -c 'import json,sys; d=json.load(sys.stdin); o=[x for x in (d.get("Objects") or []) if x];
print(json.dumps({"Objects": o[:1000], "Quiet": True}) if o else "")' <<<"$batch")"
    [[ -n "$batch" ]] || break
    awsr s3api delete-objects --bucket "$b" --delete "$batch" --output text --query 'Errors' >/dev/null
  done
  ok "s3://$b is empty"
}

lf_last_location_blocked() {
  awsr cloudformation describe-stack-resources --stack-name "$1" \
    --query "StackResources[?ResourceStatus=='DELETE_FAILED'].ResourceStatusReason" --output text 2>/dev/null \
    | grep -q "service-linked role to deregister last S3 location"
}

delete_lf_service_role() {
  local role=AWSServiceRoleForLakeFormationDataAccess task st tries=0
  while (( tries < 30 )); do
    task="$(awsr iam delete-service-linked-role --role-name "$role" --query DeletionTaskId --output text 2>/dev/null)" \
      || { ok "service-linked role $role is gone"; return 0; }
    st=IN_PROGRESS
    while [[ "$st" == IN_PROGRESS || "$st" == NOT_STARTED ]]; do
      sleep 5
      st="$(awsr iam get-service-linked-role-deletion-status --deletion-task-id "$task" --query Status --output text 2>/dev/null || echo SUCCEEDED)"
    done
    [[ "$st" == SUCCEEDED ]] && { ok "service-linked role $role deleted"; return 0; }
    log "role still has active sessions; retrying in 2 minutes"
    sleep 120; tries=$((tries + 1))
  done
  die "could not delete $role after an hour; rerun teardown.sh later"
}

delete_stack() {
  local s="$1"
  if ! stack_exists "$s"; then ok "stack $s does not exist"; return 0; fi
  log "deleting stack $s ..."
  awsr cloudformation delete-stack --stack-name "$s"
  if ! awsr cloudformation wait stack-delete-complete --stack-name "$s" && lf_last_location_blocked "$s"; then
    # Lake Formation refuses to deregister the LAST registered bucket while its service-linked
    # role exists, and the role can't be deleted while it has sessions from recent Athena/Glue
    # use (they expire within about an hour). Delete the role (Lake Formation recreates it on
    # the next deploy), retrying every 2 minutes, then delete the stack again.
    warn "Lake Formation is holding the last bucket registration; deleting its service-linked role (may take up to ~1 hour)"
    delete_lf_service_role
    awsr cloudformation delete-stack --stack-name "$s"
  fi
  if ! awsr cloudformation wait stack-delete-complete --stack-name "$s" 2>/dev/null && stack_exists "$s"; then
    err "stack $s did not delete cleanly. Failed resources:"
    awsr cloudformation describe-stack-resources --stack-name "$s" \
      --query "StackResources[?ResourceStatus=='DELETE_FAILED'].[LogicalResourceId,ResourceStatusReason]" \
      --output table || true
    die "fix the cause and rerun teardown.sh"
  fi
  ok "stack $s deleted"
}

step "Empty buckets"
for b in "${BUCKETS[@]}"; do empty_bucket "$b"; done

step "Delete stack $STREAMING_STACK"
delete_stack "$STREAMING_STACK"

step "Empty buckets again and delete stack $DATALAKE_STACK"
for b in "${BUCKETS[@]}"; do empty_bucket "$b"; done
delete_stack "$DATALAKE_STACK"

step "Leftover CloudWatch log groups"
# Services create some log groups implicitly (Lambda, Flink, Firehose), outside the stacks.
LOG_GROUPS=()
for pattern in "$PROJECT-" "/$PROJECT"; do
  while IFS= read -r g; do
    [[ -n "$g" && "$g" != "None" ]] && LOG_GROUPS+=("$g")
  done < <(awsr logs describe-log-groups --log-group-name-pattern "$pattern" \
             --query 'logGroups[].logGroupName' --output text 2>/dev/null | tr '\t' '\n')
done
if (( ${#LOG_GROUPS[@]} == 0 )); then
  ok "no project log groups left"
else
  for g in $(printf '%s\n' "${LOG_GROUPS[@]}" | sort -u); do
    awsr logs delete-log-group --log-group-name "$g" && ok "deleted log group $g"
  done
fi
GLUE_SHARED="$(awsr logs describe-log-groups --log-group-name-prefix /aws-glue/ \
                --query 'logGroups[].logGroupName' --output text 2>/dev/null || true)"
if [[ -n "$GLUE_SHARED" && "$GLUE_SHARED" != "None" ]]; then
  warn "Glue's shared log groups remain (not project-named, a few KB, near-zero cost): $GLUE_SHARED"
  warn "  delete them in the console if this account has no other Glue work."
fi

step "Verify nothing billable remains"
LEFT=0
check() {  # check LABEL VALUE
  if [[ -z "$2" || "$2" == "None" ]]; then
    printf '  %s%-26s%s none\n' "$C_GREEN" "$1" "$C_RESET"
  else
    printf '  %s%-26s%s %s\n' "$C_RED" "$1" "$C_RESET" "$2"
    LEFT=1
  fi
}
check "Kinesis streams" "$(awsr kinesis list-streams --query "StreamNames[?starts_with(@, '$PROJECT')]" --output text)"
check "Managed Flink apps" "$(awsr kinesisanalyticsv2 list-applications \
  --query "ApplicationSummaries[?starts_with(ApplicationName, '$PROJECT')].[ApplicationName,ApplicationStatus]" --output text)"
check "Glue jobs" "$(awsr glue list-jobs --query "JobNames[?starts_with(@, '$PROJECT')]" --output text)"
check "Glue crawlers" "$(awsr glue list-crawlers --query "CrawlerNames[?starts_with(@, '$PROJECT')]" --output text)"
check "Firehose streams" "$(awsr firehose list-delivery-streams \
  --query "DeliveryStreamNames[?starts_with(@, '$PROJECT')]" --output text)"
check "Lambda functions" "$(awsr lambda list-functions \
  --query "Functions[?starts_with(FunctionName, '$PROJECT')].FunctionName" --output text)"
check "S3 buckets ($PROJECT-*)" "$(awsr s3api list-buckets --query "Buckets[?starts_with(Name, '$PROJECT-')].Name" --output text)"
check "CloudFormation stacks" "$(awsr cloudformation list-stacks \
  --stack-status-filter CREATE_COMPLETE UPDATE_COMPLETE ROLLBACK_COMPLETE UPDATE_ROLLBACK_COMPLETE DELETE_FAILED \
  --query "StackSummaries[?starts_with(StackName, '$PROJECT-')].StackName" --output text)"

echo
if (( LEFT == 0 )); then
  ok "Teardown complete: nothing from the AQI build is left running or stored."
  echo "The budgets aqi-usage and aqi-card-charges are kept on purpose (they are free)."
  echo "If you started Grafana, stop it too: ./aws/grafana/stop.sh"
else
  die "Some resources are left (red above). Delete them in the console or rerun teardown.sh."
fi
