"""Kinesis producer (Python + Boto3): replays hourly AQI readings as a live event stream.

AWS port of streaming/producer.py. Readings are sent in time order, one simulated hour at a
time, so the stream looks like every station reporting live. Each reading becomes one Kinesis
record (JSON event, partition key = station_id) sent with put_records in batches of at most
500 records / 5 MB; records reported in FailedRecordCount are retried with exponential backoff.

Usage:
    python3 aws/producer/producer.py --file data/raw/station_hour.csv \
        --start 2019-11-01 --end 2019-11-03 --speed 2 \
        --stream aqi-stream --profile aqi --region ap-southeast-2
    --speed       simulated hours sent per real second
    --limit-hours stop after this many simulated hours (optional)
    --dry-run     print the batches instead of sending (no AWS calls, no credentials needed)

Stdlib + boto3 only.
"""
import argparse
import csv
import json
import random
import sys
import time
from collections import defaultdict

FIELDS = ["PM2.5", "PM10", "NO", "NO2", "NOx", "NH3", "CO", "SO2", "O3",
          "Benzene", "Toluene", "Xylene", "AQI"]
MAX_RECORDS_PER_CALL = 500
MAX_BYTES_PER_CALL = 5 * 1024 * 1024
MAX_ATTEMPTS = 8


def load_readings(path, start, end):
    """Group the readings in [start, end) by hour: {datetime: [row, ...]}."""
    by_hour = defaultdict(list)
    with open(path, newline="", encoding="utf-8-sig") as fh:
        for row in csv.DictReader(fh):
            if start <= row["Datetime"] < end:
                by_hour[row["Datetime"]].append(row)
    return dict(sorted(by_hour.items()))


def to_event(row):
    """Same event as streaming/producer.py: missing pollutants are omitted, not null."""
    event = {"station_id": row["StationId"], "event_time": row["Datetime"]}
    for f in FIELDS:
        value = (row.get(f) or "").strip()
        if value != "":
            event[f.lower().replace(".", "_")] = float(value)
    return event


def to_record(event):
    # Trailing newline: Firehose concatenates records as-is, so this makes the raw S3 objects
    # valid JSON lines. JSON parsers (Lambda, Flink, Glue) ignore the trailing whitespace.
    return {"Data": (json.dumps(event, separators=(",", ":")) + "\n").encode("utf-8"),
            "PartitionKey": event["station_id"]}


def batches(records):
    """Split records into put_records calls of <= 500 records and <= 5 MB (data + key)."""
    batch, size = [], 0
    for rec in records:
        rec_size = len(rec["Data"]) + len(rec["PartitionKey"].encode("utf-8"))
        if batch and (len(batch) >= MAX_RECORDS_PER_CALL or size + rec_size > MAX_BYTES_PER_CALL):
            yield batch
            batch, size = [], 0
        batch.append(rec)
        size += rec_size
    if batch:
        yield batch


def put_with_retry(client, stream, batch, sleep=time.sleep):
    """put_records, re-sending only the failed entries with exponential backoff + jitter."""
    pending = batch
    for attempt in range(MAX_ATTEMPTS):
        resp = client.put_records(StreamName=stream, Records=pending)
        if resp.get("FailedRecordCount", 0) == 0:
            return
        pending = [rec for rec, res in zip(pending, resp["Records"]) if "ErrorCode" in res]
        codes = sorted({res["ErrorCode"] for res in resp["Records"] if "ErrorCode" in res})
        delay = min(5.0, 0.1 * 2 ** attempt) * (0.5 + random.random())
        print(f"  retry {attempt + 1}: {len(pending)} failed ({', '.join(codes)}), "
              f"waiting {delay:.2f}s", flush=True)
        sleep(delay)
    raise RuntimeError(f"{len(pending)} records still failing after {MAX_ATTEMPTS} attempts")


def replay(hours, send, speed, limit_hours=None):
    """Send hour by hour, pacing to `speed` simulated hours per second. Returns records sent."""
    sent = 0
    for i, (hour, rows) in enumerate(hours.items()):
        if limit_hours is not None and i >= limit_hours:
            break
        t0 = time.time()
        records = [to_record(to_event(r)) for r in rows]
        for batch in batches(records):
            send(batch)
        sent += len(records)
        print(f"{hour}  sent {len(records):3d} readings  (total {sent})", flush=True)
        time.sleep(max(0.0, 1.0 / speed - (time.time() - t0)))
    return sent


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Replay station_hour.csv into Kinesis")
    ap.add_argument("--file", default="data/raw/station_hour.csv")
    ap.add_argument("--start", default="2019-11-01")
    ap.add_argument("--end", default="2019-11-03")
    ap.add_argument("--speed", type=float, default=2.0, help="simulated hours per second")
    ap.add_argument("--stream", default="aqi-stream")
    ap.add_argument("--profile", default=None, help="AWS CLI profile (e.g. aqi)")
    ap.add_argument("--region", default="ap-southeast-2")
    ap.add_argument("--limit-hours", type=int, default=None,
                    help="stop after this many simulated hours")
    ap.add_argument("--dry-run", action="store_true",
                    help="print the batches instead of sending them")
    args = ap.parse_args(argv)
    if args.speed <= 0:
        ap.error("--speed must be > 0")
    return args


def main(argv=None):
    args = parse_args(argv)
    print(f"Loading readings {args.start} .. {args.end} from {args.file}")
    hours = load_readings(args.file, args.start, args.end)
    print(f"{len(hours)} hours, {sum(map(len, hours.values()))} readings to send")

    if args.dry_run:
        def send(batch):
            size = sum(len(r["Data"]) for r in batch)
            print(f"  [dry-run] put_records stream={args.stream} records={len(batch)} "
                  f"bytes={size} first={batch[0]['Data'].decode().strip()}")
        replay(hours, send, args.speed, args.limit_hours)
        print("Dry run done (nothing sent).")
        return 0

    import boto3
    from botocore.exceptions import BotoCoreError, ClientError

    client = boto3.Session(profile_name=args.profile, region_name=args.region).client("kinesis")
    try:
        sent = replay(hours, lambda b: put_with_retry(client, args.stream, b),
                      args.speed, args.limit_hours)
    except (ClientError, BotoCoreError, RuntimeError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    print(f"Done. {sent} records sent to {args.stream}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
