"""Lambda `aqi-enrich-alert`: Kinesis trigger -> validate, enrich, alert, metrics.

AWS version of the "Lambda (enrichment)" and "Lambda -> SNS" boxes. For every batch of
Kinesis records it:

1. decodes each record (base64 JSON event from aws/producer/producer.py),
2. validates it with the same rules as streaming/stream_job.py (pollutants outside
   PLAUSIBLE_MAX or < 0 become null, AQI outside 0..1000 becomes null; records without a
   station_id or a parsable event_time are dropped and counted as invalid),
3. joins the station (stations.csv from the raw bucket, cached per container) for
   station_name / city / state, adds aqi_category, severity and ingest_time,
4. writes the whole batch as ONE JSON-lines object to
   s3://<curated>/stream/enriched/year=YYYY/month=MM/day=DD/<request_id>.json
   (partitioned by processing date, UTC),
5. publishes AT MOST ONE SNS message per invocation summarising the alerts,
6. prints one Embedded Metric Format line (namespace AQI/Stream, no dimensions).

Records that cannot be decoded are returned in batchItemFailures (the event source mapping
uses ReportBatchItemFailures + BisectBatchOnFunctionError + MaximumRetryAttempts=2).

boto3 only: no third-party dependencies.
"""
import base64
import csv
import io
import json
import os
import time
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

RAW_BUCKET = os.environ.get("RAW_BUCKET", "")
CURATED_BUCKET = os.environ.get("CURATED_BUCKET", "")
ALERTS_TOPIC_ARN = os.environ.get("ALERTS_TOPIC_ARN", "")
STATIONS_KEY = os.environ.get("STATIONS_KEY", "batch/stations/stations.csv")
METRIC_NAMESPACE = "AQI/Stream"
MAX_ALERTS_IN_MESSAGE = 10

# Same limits as pipeline/common.py PLAUSIBLE_MAX, keyed by the lower-case event field names.
PLAUSIBLE_MAX = {"pm2_5": 1000, "pm10": 1500, "no": 500, "no2": 500, "nox": 600,
                 "nh3": 500, "co": 100, "so2": 500, "o3": 500,
                 "benzene": 500, "toluene": 500, "xylene": 500}
AQI_MAX = 1000
# CPCB AQI categories: (upper bound inclusive, label), same as pipeline/common.py.
AQI_CATEGORIES = [(50, "Good"), (100, "Satisfactory"), (200, "Moderate"),
                  (300, "Poor"), (400, "Very Poor"), (10_000, "Severe")]
# Alert rules, same as streaming/stream_job.py.
ALERT_AQI = 301
SEVERE_AQI = 400
ALERT_PM25 = 250
EVENT_TIME_FORMAT = "%Y-%m-%d %H:%M:%S"

# Clients are created once per container and reused across invocations.
s3 = boto3.client("s3")
sns = boto3.client("sns")

_stations = None  # {station_id: {"station_name", "city", "state"}}, loaded once per container


# ---------------------------------------------------------------------------- stations
def parse_stations(text):
    """Parse the Kaggle stations.csv (StationId,StationName,City,State,Status)."""
    if text.startswith("﻿"):  # UTF-8 BOM left over after a plain utf-8 decode
        text = text[1:]
    stations = {}
    for row in csv.DictReader(io.StringIO(text)):
        row = {(k or "").strip().lstrip("﻿"): (v or "").strip() for k, v in row.items()}
        sid = row.get("StationId")
        if sid:
            stations[sid] = {"station_name": row.get("StationName") or None,
                             "city": row.get("City") or None,
                             "state": row.get("State") or None}
    return stations


def get_stations():
    """Load stations.csv from the raw bucket once per container (cached globally).

    A missing file is not fatal: events are still written, just without city/state, and the
    load is retried on the next invocation.
    """
    global _stations
    if _stations is None:
        try:
            body = s3.get_object(Bucket=RAW_BUCKET, Key=STATIONS_KEY)["Body"].read()
        except s3.exceptions.NoSuchKey:
            print(json.dumps({"level": "WARN", "msg": "stations file not found",
                              "bucket": RAW_BUCKET, "key": STATIONS_KEY}))
            return {}
        _stations = parse_stations(body.decode("utf-8-sig"))
    return _stations


# ---------------------------------------------------------------------------- rules
def aqi_category(aqi):
    if aqi is None:
        return None
    for upper, label in AQI_CATEGORIES:
        if aqi <= upper:
            return label
    return "Severe"


def severity(aqi, pm2_5):
    if (aqi is not None and aqi > SEVERE_AQI) or (pm2_5 is not None and pm2_5 > ALERT_PM25):
        return "SEVERE"
    if aqi is not None and aqi >= ALERT_AQI:
        return "VERY_POOR"
    return None


def _number(value):
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number else None  # drop NaN


def validate(event):
    """Return a cleaned copy of the event, or None if it lacks station_id / event_time."""
    if not isinstance(event, dict):
        return None
    station_id = event.get("station_id")
    event_time = event.get("event_time")
    if not isinstance(station_id, str) or not station_id.strip() or not isinstance(event_time, str):
        return None
    try:
        parsed = datetime.strptime(event_time.strip()[:19], EVENT_TIME_FORMAT)
    except ValueError:
        return None
    clean = {"station_id": station_id.strip(), "event_time": parsed.strftime(EVENT_TIME_FORMAT)}
    for field, upper in PLAUSIBLE_MAX.items():
        value = _number(event.get(field))
        clean[field] = value if value is not None and 0 <= value <= upper else None
    aqi = _number(event.get("aqi"))
    clean["aqi"] = aqi if aqi is not None and 0 <= aqi <= AQI_MAX else None
    return clean


def enrich(clean, stations, ingest_time, record_meta):
    station = stations.get(clean["station_id"], {})
    out = dict(clean)
    out["station_name"] = station.get("station_name")
    out["city"] = station.get("city")
    out["state"] = station.get("state")
    out["aqi_category"] = aqi_category(clean["aqi"])
    out["severity"] = severity(clean["aqi"], clean["pm2_5"])
    out["ingest_time"] = ingest_time
    out.update(record_meta)
    return out


# ---------------------------------------------------------------------------- outputs
def enriched_key(now, request_id):
    return (f"stream/enriched/year={now:%Y}/month={now:%m}/day={now:%d}/"
            f"{request_id}.json")


def alert_message(alerts):
    """One summary message: total count plus the worst readings (by AQI, then PM2.5)."""
    worst = sorted(alerts, key=lambda a: (a["aqi"] or 0, a["pm2_5"] or 0), reverse=True)
    severe = sum(1 for a in alerts if a["severity"] == "SEVERE")
    subject = f"AQI alert: {len(alerts)} hazardous reading(s), {severe} severe"
    lines = [f"{len(alerts)} hazardous air-quality reading(s) in this batch "
             f"({severe} SEVERE, {len(alerts) - severe} VERY_POOR).",
             f"Worst {min(len(worst), MAX_ALERTS_IN_MESSAGE)}:", ""]
    for a in worst[:MAX_ALERTS_IN_MESSAGE]:
        place = ", ".join(p for p in (a.get("station_name"), a.get("city")) if p) or "unknown station"
        lines.append(f"- {a['severity']}: {place} ({a['station_id']}) at {a['event_time']}: "
                     f"AQI {_fmt(a['aqi'])} ({a.get('aqi_category') or 'n/a'}), "
                     f"PM2.5 {_fmt(a['pm2_5'])}, PM10 {_fmt(a['pm10'])}")
    if len(worst) > MAX_ALERTS_IN_MESSAGE:
        lines.append(f"... and {len(worst) - MAX_ALERTS_IN_MESSAGE} more (see the curated "
                     f"stream/enriched/ data).")
    return subject[:100], "\n".join(lines)


def _fmt(value):
    return "n/a" if value is None else f"{value:g}"


def publish_alerts(alerts):
    """Publish one SNS message. Failure is logged, not raised: the batch is already in S3 and
    a retry would only duplicate it."""
    subject, message = alert_message(alerts)
    try:
        sns.publish(TopicArn=ALERTS_TOPIC_ARN, Subject=subject, Message=message)
        return True
    except ClientError as exc:
        print(json.dumps({"level": "ERROR", "msg": "SNS publish failed", "error": str(exc)}))
        return False


def emf_line(metrics, now_ms):
    """Embedded Metric Format log line: namespace AQI/Stream, no dimensions (low cardinality)."""
    units = {"RecordsProcessed": "Count", "InvalidRecords": "Count", "AlertsRaised": "Count",
             "MaxAQI": "None", "EndToEndLagSeconds": "Seconds"}
    present = {k: v for k, v in metrics.items() if v is not None}
    return json.dumps({
        "_aws": {"Timestamp": now_ms,
                 "CloudWatchMetrics": [{"Namespace": METRIC_NAMESPACE, "Dimensions": [[]],
                                        "Metrics": [{"Name": k, "Unit": units[k]} for k in present]}]},
        **present})


# ---------------------------------------------------------------------------- handler
def handler(event, context):
    started = time.time()
    now = datetime.now(timezone.utc)
    ingest_time = now.strftime("%Y-%m-%d %H:%M:%S.") + f"{now.microsecond // 1000:03d}"
    records = event.get("Records", [])

    failures, enriched, invalid = [], [], 0
    oldest_arrival = None
    stations = get_stations() if records else {}

    for record in records:
        kinesis = record.get("kinesis", {})
        seq = kinesis.get("sequenceNumber")
        try:
            payload = json.loads(base64.b64decode(kinesis["data"]))
        except (KeyError, TypeError, ValueError):
            # Undecodable: report it so Lambda retries from here (bisect + 2 retries, then skip).
            failures.append({"itemIdentifier": seq})
            continue
        arrival = kinesis.get("approximateArrivalTimestamp")
        if isinstance(arrival, (int, float)):
            oldest_arrival = arrival if oldest_arrival is None else min(oldest_arrival, arrival)
        clean = validate(payload)
        if clean is None:
            invalid += 1
            continue
        enriched.append(enrich(clean, stations, ingest_time,
                               {"kinesis_sequence_number": seq,
                                "partition_key": kinesis.get("partitionKey")}))

    if enriched:
        body = "\n".join(json.dumps(r, separators=(",", ":")) for r in enriched) + "\n"
        s3.put_object(Bucket=CURATED_BUCKET, Key=enriched_key(now, context.aws_request_id),
                      Body=body.encode("utf-8"), ContentType="application/x-ndjson")

    alerts = [r for r in enriched if r["severity"]]
    if alerts:
        publish_alerts(alerts)

    aqis = [r["aqi"] for r in enriched if r["aqi"] is not None]
    metrics = {"RecordsProcessed": len(enriched), "InvalidRecords": invalid,
               "AlertsRaised": len(alerts), "MaxAQI": max(aqis) if aqis else None,
               "EndToEndLagSeconds": round(time.time() - oldest_arrival, 3)
               if oldest_arrival is not None else None}
    print(emf_line(metrics, int(started * 1000)))
    return {"batchItemFailures": failures}
