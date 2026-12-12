"""Glue 4.0 streaming job `aqi-stream-etl`: Kinesis -> cleaned Parquet in the curated zone.

AWS version of the "Glue Streaming ETL" box. Every 60 seconds (forEachBatch windowSize) the
new Kinesis records are parsed with an explicit schema (inferSchema=false), validated with the
same rules as the Lambda and streaming/stream_job.py (pollutants outside PLAUSIBLE_MAX or < 0
-> null, AQI outside 0..1000 -> null, rows without station_id / event_time dropped), stamped
with ingest_time / ingest_date and appended as Parquet to
    s3://<curated>/stream/readings/ingest_date=YYYY-MM-DD/
The Spark checkpoint lives in s3://<artifacts>/glue-temp/checkpoints/stream_etl/ so a restarted
job resumes where it stopped (the first run starts at TRIM_HORIZON).

Job arguments: --STREAM_ARN --CURATED_BUCKET --ARTIFACTS_BUCKET (set as DefaultArguments in
aws/infra/02-streaming.yaml). The job is created stopped; start/stop it with the demo scripts.
"""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "STREAM_ARN", "CURATED_BUCKET", "ARTIFACTS_BUCKET"])

# Same limits as pipeline/common.py PLAUSIBLE_MAX (lower-case event field names).
PLAUSIBLE_MAX = {"pm2_5": 1000, "pm10": 1500, "no": 500, "no2": 500, "nox": 600,
                 "nh3": 500, "co": 100, "so2": 500, "o3": 500,
                 "benzene": 500, "toluene": 500, "xylene": 500}
AQI_MAX = 1000
# Explicit DDL schema of the stream event (see aws/ARCHITECTURE.md "Stream event").
EVENT_SCHEMA = ", ".join(["`station_id` STRING", "`event_time` STRING"]
                         + [f"`{c}` DOUBLE" for c in list(PLAUSIBLE_MAX) + ["aqi"]])
OUTPUT_PATH = f"s3://{args['CURATED_BUCKET']}/stream/readings/"
CHECKPOINT = f"s3://{args['ARTIFACTS_BUCKET']}/glue-temp/checkpoints/stream_etl/"

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

events = glue_context.create_data_frame.from_options(
    connection_type="kinesis",
    connection_options={
        "streamARN": args["STREAM_ARN"],
        "startingPosition": "TRIM_HORIZON",
        "classification": "json",
        "inferSchema": "false",
        "schema": EVENT_SCHEMA,
        "addRecordTimestamp": "true",       # adds __src_timestamp (Kinesis arrival time)
        "emitConsumerLagMetrics": "true",   # glue.driver.streaming.maxConsumerLagInMs
        "avoidEmptyBatches": "true",
    },
    transformation_ctx="kinesis_source",
)


def arrival_time(df):
    """Kinesis arrival time from __src_timestamp (epoch millis or timestamp), else null."""
    src_type = dict(df.dtypes).get("__src_timestamp")
    if src_type is None:
        return F.lit(None).cast("timestamp")
    if src_type in ("bigint", "int", "double"):
        return (F.col("__src_timestamp") / 1000).cast("timestamp")
    return F.col("__src_timestamp").cast("timestamp")


def clean(df):
    """Validate + clean exactly like the Lambda (aws/lambda/enrich_alert/handler.py)."""
    df = (df.withColumn("station_id", F.trim("station_id"))
            .withColumn("event_time", F.to_timestamp(F.substring("event_time", 1, 19),
                                                     "yyyy-MM-dd HH:mm:ss"))
            .filter(F.col("station_id").isNotNull() & (F.col("station_id") != "")
                    & F.col("event_time").isNotNull()))
    for c, hi in PLAUSIBLE_MAX.items():
        df = df.withColumn(c, F.when((F.col(c) >= 0) & (F.col(c) <= hi), F.col(c)))
    df = df.withColumn("aqi", F.when((F.col("aqi") >= 0) & (F.col("aqi") <= AQI_MAX), F.col("aqi")))
    now = F.current_timestamp()
    return (df.withColumn("kinesis_arrival_time", arrival_time(df))
              .withColumn("ingest_time", now)
              .withColumn("ingest_date", F.date_format(now, "yyyy-MM-dd"))
              .select("station_id", "event_time", *PLAUSIBLE_MAX.keys(), "aqi",
                      "kinesis_arrival_time", "ingest_time", "ingest_date"))


def process_batch(batch_df, batch_id):
    if batch_df.count() == 0:
        return
    out = clean(batch_df)
    (out.write.mode("append")
        .partitionBy("ingest_date")
        .parquet(OUTPUT_PATH))
    print(f"batch {batch_id}: wrote cleaned readings to {OUTPUT_PATH}", flush=True)


glue_context.forEachBatch(
    frame=events,
    batch_function=process_batch,
    options={"windowSize": "60 seconds", "checkpointLocation": CHECKPOINT},
)
job.commit()
