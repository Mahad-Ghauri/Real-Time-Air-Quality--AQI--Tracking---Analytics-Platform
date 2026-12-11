"""Kafka producer: replays hourly AQI readings as a live event stream.

Replaces the Python + Boto3 producer -> Kinesis Data Streams in the AWS design.
Readings are sent in time order, one simulated hour at a time, so the stream
looks like every station reporting live.

Usage (inside the spark container):
    python streaming/producer.py --start 2019-11-01 --end 2019-11-15 --speed 2
    --speed = simulated hours sent per real second
"""
import argparse
import csv
import json
import os
import time
from collections import defaultdict

from kafka import KafkaProducer

FIELDS = ["PM2.5", "PM10", "NO", "NO2", "NOx", "NH3", "CO", "SO2", "O3",
          "Benzene", "Toluene", "Xylene", "AQI"]


def load_readings(path, start, end):
    """Group the readings in [start, end) by hour: {datetime: [row, ...]}."""
    by_hour = defaultdict(list)
    with open(path, newline="") as fh:
        for row in csv.DictReader(fh):
            if start <= row["Datetime"] < end:
                by_hour[row["Datetime"]].append(row)
    return dict(sorted(by_hour.items()))


def to_event(row):
    event = {"station_id": row["StationId"], "event_time": row["Datetime"]}
    for f in FIELDS:
        if row[f] != "":
            event[f.lower().replace(".", "_")] = float(row[f])
    return event


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", default="/home/jovyan/work/data/raw/station_hour.csv")
    ap.add_argument("--start", default="2019-11-01")
    ap.add_argument("--end", default="2019-11-08")
    ap.add_argument("--speed", type=float, default=2.0, help="simulated hours per second")
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
    ap.add_argument("--topic", default="aqi-stream")
    args = ap.parse_args()

    print(f"Loading readings {args.start} .. {args.end} from {args.file}")
    hours = load_readings(args.file, args.start, args.end)
    print(f"{len(hours)} hours, {sum(map(len, hours.values()))} readings to send")

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=str.encode,
        value_serializer=lambda v: json.dumps(v).encode(),
        linger_ms=50,
    )
    sent = 0
    for hour, rows in hours.items():
        t0 = time.time()
        for row in rows:
            # key = station id: all readings of one station go to the same partition (keeps order)
            producer.send(args.topic, key=row["StationId"], value=to_event(row))
        sent += len(rows)
        producer.flush()
        print(f"{hour}  sent {len(rows):3d} readings  (total {sent})", flush=True)
        time.sleep(max(0.0, 1.0 / args.speed - (time.time() - t0)))
    producer.close()
    print("Done.")


if __name__ == "__main__":
    main()
