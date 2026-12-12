"""Lambda `aqi-orchestrator`: the "AWS Lambda (Triggers / Orchestration)" box of the diagram.

EventBridge sends it every Glue job and Glue crawler state change of this project
(names starting with "<project>-"). It then:

1. chains the batch pipeline (control / trigger flow):
     aqi-etl-clean     SUCCEEDED -> start aqi-etl-aggregate + crawler aqi-crawl-curated
     aqi-etl-aggregate SUCCEEDED -> start crawler aqi-crawl-analytical
     aqi-stream-etl    STOPPED   -> start crawler aqi-crawl-stream-out
2. notifies through SNS (Lambda -> SNS): one message per failed / timed-out job or failed
   crawler, and one "batch pipeline finished" message when the analytical crawler succeeds,
3. reports to CloudWatch (Lambda -> CloudWatch): one Embedded Metric Format line per event,
   namespace AQI/Pipeline, metrics PipelineStepsSucceeded / PipelineStepsFailed (no dimensions),
4. after each successful crawl, writes a Lake Formation governance report to its log group
   (Lake Formation <-> CloudWatch "Permissions & Governance" link): data-lake admins,
   registered S3 locations and the permissions granted on the catalog database.

A STOPPED streaming job is normal (demo_stop.sh), so it is not reported as a failure.
boto3 only: no third-party dependencies.
"""
import json
import os
import time

import boto3
from botocore.exceptions import ClientError

PROJECT = os.environ.get("PROJECT", "aqi")
ALERTS_TOPIC_ARN = os.environ.get("ALERTS_TOPIC_ARN", "")
GLUE_DATABASE = os.environ.get("GLUE_DATABASE", f"{PROJECT}_lake")
METRIC_NAMESPACE = "AQI/Pipeline"

JOB_CLEAN = f"{PROJECT}-etl-clean"
JOB_AGGREGATE = f"{PROJECT}-etl-aggregate"
JOB_STREAM = f"{PROJECT}-stream-etl"
CRAWL_CURATED = f"{PROJECT}-crawl-curated"
CRAWL_ANALYTICAL = f"{PROJECT}-crawl-analytical"
CRAWL_STREAM_OUT = f"{PROJECT}-crawl-stream-out"

# What to start when a step succeeds: (kind, name) pairs.
NEXT_STEPS = {
    ("job", JOB_CLEAN, "SUCCEEDED"): [("job", JOB_AGGREGATE), ("crawler", CRAWL_CURATED)],
    ("job", JOB_AGGREGATE, "SUCCEEDED"): [("crawler", CRAWL_ANALYTICAL)],
    ("job", JOB_STREAM, "STOPPED"): [("crawler", CRAWL_STREAM_OUT)],
}
JOB_FAILED_STATES = {"FAILED", "TIMEOUT", "ERROR", "EXPIRED"}

glue = boto3.client("glue")
sns = boto3.client("sns")
lakeformation = boto3.client("lakeformation")


def parse(event):
    """EventBridge Glue event -> (kind, name, state) or None if it is not one of ours."""
    detail = event.get("detail") or {}
    dtype = event.get("detail-type", "")
    if dtype == "Glue Job State Change":
        kind, name, state = "job", detail.get("jobName", ""), detail.get("state", "")
    elif dtype == "Glue Crawler State Change":
        kind, name, state = "crawler", detail.get("crawlerName", ""), detail.get("state", "")
    else:
        return None
    if not name.startswith(f"{PROJECT}-"):
        return None
    return kind, name, state.upper()


def start(kind, name):
    """Start a Glue job or crawler; an already-running target is not an error."""
    try:
        if kind == "job":
            run_id = glue.start_job_run(JobName=name)["JobRunId"]
            return f"started job {name} ({run_id})"
        glue.start_crawler(Name=name)
        return f"started crawler {name}"
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("CrawlerRunningException", "ConcurrentRunsExceededException"):
            return f"{kind} {name} already running"
        raise


def notify(subject, lines):
    if not ALERTS_TOPIC_ARN:
        return
    sns.publish(TopicArn=ALERTS_TOPIC_ARN, Subject=subject[:100], Message="\n".join(lines))


def emit_metrics(succeeded, failed, step):
    """One CloudWatch Embedded Metric Format line (logs only, no PutMetricData call)."""
    print(json.dumps({
        "_aws": {"Timestamp": int(time.time() * 1000), "CloudWatchMetrics": [{
            "Namespace": METRIC_NAMESPACE, "Dimensions": [[]],
            "Metrics": [{"Name": "PipelineStepsSucceeded", "Unit": "Count"},
                        {"Name": "PipelineStepsFailed", "Unit": "Count"}]}]},
        "PipelineStepsSucceeded": succeeded, "PipelineStepsFailed": failed, "step": step}))


def governance_report():
    """Lake Formation state, logged to CloudWatch Logs. Never raises: audit only."""
    report = {"type": "lake_formation_governance", "database": GLUE_DATABASE}
    try:
        settings = lakeformation.get_data_lake_settings()["DataLakeSettings"]
        report["data_lake_admins"] = [a.get("DataLakePrincipalIdentifier")
                                      for a in settings.get("DataLakeAdmins", [])]
    except ClientError as e:
        report["data_lake_admins_error"] = e.response.get("Error", {}).get("Code", str(e))
    try:
        resources = lakeformation.list_resources().get("ResourceInfoList", [])
        report["registered_locations"] = [r.get("ResourceArn") for r in resources]
    except ClientError as e:
        report["registered_locations_error"] = e.response.get("Error", {}).get("Code", str(e))
    try:
        perms = lakeformation.list_permissions(
            Resource={"Database": {"Name": GLUE_DATABASE}}).get("PrincipalResourcePermissions", [])
        report["database_permissions"] = [
            {"principal": p.get("Principal", {}).get("DataLakePrincipalIdentifier"),
             "permissions": p.get("Permissions", [])} for p in perms]
    except ClientError as e:
        report["database_permissions_error"] = e.response.get("Error", {}).get("Code", str(e))
    print(json.dumps(report))
    return report


def handler(event, context):
    parsed = parse(event)
    if parsed is None:
        return {"ignored": True}
    kind, name, state = parsed
    step = f"{kind} {name} {state}"
    print(json.dumps({"type": "pipeline_event", "kind": kind, "name": name, "state": state}))

    actions = []
    if kind == "job" and state in JOB_FAILED_STATES:
        msg = (event.get("detail") or {}).get("message", "")
        notify(f"AQI pipeline: Glue job {name} {state}",
               [f"Glue job {name} ended in state {state}.", msg,
                f"Logs: CloudWatch log group /aws-glue/jobs/error"])
        emit_metrics(0, 1, step)
        return {"step": step, "actions": ["notified failure"]}

    if kind == "crawler" and state == "FAILED":
        msg = (event.get("detail") or {}).get("errorMessage", "")
        notify(f"AQI pipeline: crawler {name} FAILED", [f"Crawler {name} failed.", msg])
        emit_metrics(0, 1, step)
        return {"step": step, "actions": ["notified failure"]}

    for target in NEXT_STEPS.get((kind, name, state), []):
        actions.append(start(*target))

    if kind == "crawler" and state == "SUCCEEDED":
        governance_report()
        actions.append("logged Lake Formation governance report")
        if name == CRAWL_ANALYTICAL:
            notify("AQI pipeline: batch run finished",
                   ["The batch pipeline finished:",
                    f"  {JOB_CLEAN} -> {JOB_AGGREGATE} -> {CRAWL_CURATED} + {CRAWL_ANALYTICAL}",
                    f"Tables in Glue database {GLUE_DATABASE} are ready for Athena and Grafana."])
            actions.append("notified pipeline finished")

    finished = (kind == "job" and state in ("SUCCEEDED", "STOPPED")) or \
               (kind == "crawler" and state == "SUCCEEDED")
    if finished:
        emit_metrics(1, 0, step)
    print(json.dumps({"type": "pipeline_actions", "step": step, "actions": actions}))
    return {"step": step, "actions": actions}
