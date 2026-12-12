#!/usr/bin/env bash
# Spend and "what is billing right now" check. Free to run: it uses the Free Tier and Budgets
# APIs only. Cost Explorer costs 0.01 USD per call, so it is used only with --ce.
#
#   ./aws/scripts/cost_check.sh        # account plan, budgets, hourly-billed resources
#   ./aws/scripts/cost_check.sh --ce   # also month-to-date cost by service (1 Cost Explorer call)
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

USE_CE=false
[[ "${1:-}" == "--ce" ]] && USE_CE=true

require_cmd aws python3
require_login
ACCOUNT="$(account_id)"

# Python helpers (portable to python3 >= 3.8; quoted heredocs so bash leaves them alone).
IFS= read -r -d '' PY_PLAN <<'PY' || true
import json, sys
d = json.load(sys.stdin)
for k in ("accountPlanType", "accountPlanStatus", "accountPlanExpirationDate"):
    if k in d:
        print("  %-28s %s" % (k, d[k]))
c = d.get("accountPlanRemainingCredits")
for c in (c if isinstance(c, list) else [c] if c else []):
    print("  %-28s %s %s" % ("remaining credits", c.get("amount"), c.get("unit", "USD")))
PY

IFS= read -r -d '' PY_BUDGETS <<'PY' || true
import json, sys
want = sys.argv[1:]
found = {b["BudgetName"]: b for b in json.load(sys.stdin).get("Budgets", [])}
print("  %-18s %9s %9s %9s   used" % ("budget", "limit", "actual", "forecast"))
for name in want:
    b = found.get(name)
    if not b:
        print("  %-18s (not found)" % name)
        continue
    lim = float(b["BudgetLimit"]["Amount"])
    unit = b["BudgetLimit"]["Unit"]
    spend = b.get("CalculatedSpend", {})
    act = float(spend.get("ActualSpend", {}).get("Amount", 0))
    fc = spend.get("ForecastedSpend", {}).get("Amount")
    fc_s = "%9.2f" % float(fc) if fc is not None else "%9s" % "-"
    pct = act / lim * 100 if lim else 0.0
    flag = "  <-- over 80%" if pct >= 80 else ""
    print("  %-18s %9.2f %9.2f %s  %5.1f%% of the %s %s limit%s"
          % (name, lim, act, fc_s, pct, b.get("TimeUnit", "").lower(), unit, flag))
PY

IFS= read -r -d '' PY_CE <<'PY' || true
import json, sys
d = json.load(sys.stdin)
rows = [(g["Keys"][0], float(g["Metrics"]["UnblendedCost"]["Amount"]))
        for r in d["ResultsByTime"] for g in r["Groups"]]
rows = sorted((r for r in rows if r[1] >= 0.005), key=lambda r: -r[1])
for name, amt in rows:
    print("  %-50s %8.2f USD" % (name[:50], amt))
print("  %-50s %8.2f USD" % ("TOTAL usage before credits", sum(a for _, a in rows)))
PY

step "Account plan (Free Tier API)"
if PLAN="$(awsg freetier get-account-plan-state --output json 2>&1)"; then
  python3 -c "$PY_PLAN" <<<"$PLAN"
else
  warn "could not read the account plan: $PLAN"
fi

step "Budgets (us-east-1)"
if BUDGET_JSON="$(awsg budgets describe-budgets --account-id "$ACCOUNT" --output json 2>&1)"; then
  python3 -c "$PY_BUDGETS" "${BUDGETS[@]}" <<<"$BUDGET_JSON"
else
  warn "could not read budgets: $BUDGET_JSON"
fi

step "Hourly-billed resources in $REGION"
RUNNING_COST=false
FS="$(flink_status)"
case "$FS" in
  NONE) printf '  %-34s %s\n' "Managed Flink $FLINK_APP" "not deployed" ;;
  READY) printf '  %-34s %s\n' "Managed Flink $FLINK_APP" "READY (stopped, no charge)" ;;
  *) printf '  %s%-34s %s  <-- BILLING ~0.28 USD/h%s\n' "$C_RED" "Managed Flink $FLINK_APP" "$FS" "$C_RESET"; RUNNING_COST=true ;;
esac

for job in "$JOB_STREAM" "$JOB_CLEAN" "$JOB_AGGREGATE"; do
  if ! awsr glue get-job --job-name "$job" >/dev/null 2>&1; then
    printf '  %-34s %s\n' "Glue job $job" "not deployed"; continue
  fi
  n="$(glue_active_runs "$job" | wc -l | tr -d ' ')"
  if (( n > 0 )); then
    printf '  %s%-34s %s active run(s)  <-- BILLING%s\n' "$C_RED" "Glue job $job" "$n" "$C_RESET"
    RUNNING_COST=true
  else
    printf '  %-34s %s\n' "Glue job $job" "no active runs"
  fi
done

if SHARDS="$(awsr kinesis describe-stream-summary --stream-name "$STREAM_NAME" \
              --query 'StreamDescriptionSummary.[OpenShardCount,StreamModeDetails.StreamMode,StreamStatus]' \
              --output text 2>/dev/null)"; then
  read -r count mode sstatus <<<"$SHARDS"
  printf '  %-34s %s shard(s), %s, %s  (~%s USD/day while deployed)\n' "Kinesis $STREAM_NAME" "$count" "$mode" "$sstatus" \
    "$(python3 -c "print('%.2f' % ($count * 0.0184 * 24))")"
else
  printf '  %-34s %s\n' "Kinesis $STREAM_NAME" "not deployed"
fi

CRAWLING="$(awsr glue list-crawlers --output text --query "CrawlerNames[?starts_with(@, '$PROJECT')]" 2>/dev/null | tr '\t' '\n' \
  | while read -r c; do [[ -n "$c" ]] && [[ "$(awsr glue get-crawler --name "$c" --query Crawler.State --output text)" != "READY" ]] && echo "$c"; done || true)"
[[ -n "$CRAWLING" ]] && printf '  %-34s %s\n' "Crawlers running (short)" "$(echo "$CRAWLING" | tr '\n' ' ')"

if $USE_CE; then
  step "Cost Explorer: month to date by service (1 call = 0.01 USD)"
  read -r START END < <(python3 -c '
import datetime as d
t = d.date.today()
print(t.replace(day=1), t + d.timedelta(days=1))')
  awsg ce get-cost-and-usage --time-period Start="$START",End="$END" --granularity MONTHLY \
    --metrics UnblendedCost --group-by Type=DIMENSION,Key=SERVICE \
    --filter '{"Not":{"Dimensions":{"Key":"RECORD_TYPE","Values":["Credit","Refund"]}}}' --output json \
  | python3 -c "$PY_CE"
  echo "  (Credits are applied on the invoice; budget aqi-card-charges tracks what would reach the card.)"
else
  log "Skipping Cost Explorer (0.01 USD per call). Use --ce for month-to-date cost by service."
fi

echo
if $RUNNING_COST; then
  banner "Hourly-billed demo resources are RUNNING. Stop them:  ./aws/scripts/demo_stop.sh"
else
  ok "Nothing hourly-billed is running apart from the Kinesis shard (if deployed)."
fi
