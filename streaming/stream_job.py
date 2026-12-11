"""Stage 7 — Spark Structured Streaming consumer.

One job covers the streaming boxes of the AWS architecture:

  Kinesis Firehose -> S3 Raw     : every event is written to HDFS /aqi/stream/events (Parquet)
  Lambda (enrichment)            : city/state join + AQI category + severity level
  Kinesis Data Analytics         : 6-hour event-time windows per city (avg PM2.5, max AQI)
  Lambda -> SNS (alerts)         : hazardous readings written to MongoDB `alerts`
  CloudWatch (monitoring)        : per-batch metrics written to MongoDB `stream_metrics`

Run (inside the spark container):
    spark-submit streaming/stream_job.py
"""
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, "/home/jovyan/work/pipeline")
from pymongo import MongoClient, UpdateOne
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

from common import (RAW, STREAM, CHECKPOINTS, KAFKA_BOOTSTRAP, KAFKA_TOPIC, MONGO_URI, MONGO_DB,
                    PLAUSIBLE_MAX, spark_session, aqi_category_expr)

# Alert rules: CPCB AQI >= 301 is "Very Poor"; hourly PM2.5 above 250 µg/m³ is in the "Severe" band.
ALERT_AQI = 301
ALERT_PM25 = 250
TRIGGER = "5 seconds"

spark = spark_session("stage7-streaming")
spark.sparkContext.setLogLevel("WARN")

event_schema = StructType(
    [StructField("station_id", StringType()), StructField("event_time", StringType())]
    + [StructField(c, DoubleType()) for c in
       ["pm2_5", "pm10", "no", "no2", "nox", "nh3", "co", "so2", "o3", "benzene", "toluene", "xylene", "aqi"]])

stations = (spark.read.csv(f"{RAW}/stations.csv", header=True)
            .toDF("station_id", "station_name", "city", "state", "status")
            .select("station_id", "station_name", "city", "state"))

# ---- Ingest from Kafka ---------------------------------------------------------------
events = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
          .option("subscribe", KAFKA_TOPIC)
          .option("startingOffsets", "latest")
          .option("maxOffsetsPerTrigger", 20000)
          .load()
          .select(F.col("timestamp").alias("kafka_ts"),
                  F.from_json(F.col("value").cast("string"), event_schema).alias("e"))
          .select("kafka_ts", "e.*")
          .withColumn("event_time", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss")))

# ---- Validation: same rules as the batch cleaning in Stage 3 -------------------------
events = events.filter(F.col("station_id").isNotNull() & F.col("event_time").isNotNull())
for c, hi in PLAUSIBLE_MAX.items():
    c = c.lower()
    events = events.withColumn(c, F.when((F.col(c) < 0) | (F.col(c) > hi), None).otherwise(F.col(c)))
events = events.withColumn("aqi", F.when((F.col("aqi") < 0) | (F.col("aqi") > 1000), None)
                                   .otherwise(F.col("aqi")))

# ---- Enrichment ("Lambda") ------------------------------------------------------------
enriched = (events.join(F.broadcast(stations), "station_id", "left")
            .withColumn("aqi_category", F.expr(aqi_category_expr("aqi")))
            .withColumn("severity", F.when((F.col("aqi") > 400) | (F.col("pm2_5") > ALERT_PM25), "SEVERE")
                                     .when(F.col("aqi") >= ALERT_AQI, "VERY_POOR"))
            .withColumn("date", F.to_date("event_time")))

mongo = MongoClient(MONGO_URI)[MONGO_DB]
mongo.alerts.create_index([("station_id", 1), ("event_time", 1)], unique=True)
mongo.stream_windows.create_index([("city", 1), ("window_start", 1)], unique=True)


# ---- Sink 1: Raw events to HDFS + alerts + metrics (foreachBatch) ---------------------
def process_batch(batch_df, batch_id):
    started = time.time()
    batch_df = batch_df.cache()
    n = batch_df.count()
    if n == 0:
        batch_df.unpersist()
        return
    batch_df.drop("kafka_ts").write.mode("append").partitionBy("date").parquet(f"{STREAM}/events")

    alerts = (batch_df.filter(F.col("severity").isNotNull())
              .select("station_id", "station_name", "city", "state", "event_time", "pm2_5", "pm10",
                      "aqi", "aqi_category", "severity").collect())
    if alerts:
        now = datetime.now(timezone.utc)
        ops = []
        for a in alerts:
            doc = {k: v for k, v in a.asDict().items() if v is not None}
            doc["message"] = (f"{doc['severity'].replace('_', ' ').title()} air in {doc.get('city', '?')} "
                              f"({doc['station_id']}): AQI {doc.get('aqi', 'n/a')}, PM2.5 {doc.get('pm2_5', 'n/a')}")
            doc["alerted_at"] = now
            ops.append(UpdateOne({"station_id": doc["station_id"], "event_time": doc["event_time"]},
                                 {"$setOnInsert": doc}, upsert=True))
        mongo.alerts.bulk_write(ops, ordered=False)

    stats = batch_df.agg(F.max("event_time").alias("max_event_time"),
                         F.countDistinct("station_id").alias("stations"),
                         F.max("kafka_ts").alias("last_kafka_ts")).first()
    mongo.stream_metrics.insert_one({
        "batch_id": batch_id, "records": n, "alerts": len(alerts), "stations": stats["stations"],
        "max_event_time": stats["max_event_time"],
        "processing_seconds": round(time.time() - started, 2),
        "ingest_lag_seconds": round(time.time() - stats["last_kafka_ts"].timestamp(), 2),
        "processed_at": datetime.now(timezone.utc)})
    print(f"batch {batch_id}: {n} records, {len(alerts)} alerts, up to {stats['max_event_time']}", flush=True)
    batch_df.unpersist()


q_events = (enriched.writeStream.foreachBatch(process_batch)
            .option("checkpointLocation", f"{CHECKPOINTS}/events")
            .trigger(processingTime=TRIGGER).start())

# ---- Sink 2: windowed city aggregates ("Kinesis Data Analytics") ---------------------
windows = (enriched.withWatermark("event_time", "12 hours")
           .groupBy(F.window("event_time", "6 hours"), "city")
           .agg(F.round(F.avg("pm2_5"), 1).alias("avg_pm2_5"),
                F.round(F.avg("aqi"), 1).alias("avg_aqi"),
                F.max("aqi").alias("max_aqi"),
                F.count("*").alias("readings"),
                F.approx_count_distinct("station_id").alias("stations")))


def upsert_windows(batch_df, batch_id):
    ops = []
    for r in batch_df.collect():
        d = r.asDict(recursive=True)
        if d["city"] is None:
            continue
        doc = {"city": d["city"], "window_start": d["window"]["start"], "window_end": d["window"]["end"],
               **{k: d[k] for k in ["avg_pm2_5", "avg_aqi", "max_aqi", "readings", "stations"]},
               "updated_at": datetime.now(timezone.utc)}
        ops.append(UpdateOne({"city": doc["city"], "window_start": doc["window_start"]},
                             {"$set": doc}, upsert=True))
    if ops:
        mongo.stream_windows.bulk_write(ops, ordered=False)


q_windows = (windows.writeStream.outputMode("update").foreachBatch(upsert_windows)
             .option("checkpointLocation", f"{CHECKPOINTS}/windows")
             .trigger(processingTime=TRIGGER).start())

print("Streaming job started. Waiting for events on topic", KAFKA_TOPIC, flush=True)
spark.streams.awaitAnyTermination()
