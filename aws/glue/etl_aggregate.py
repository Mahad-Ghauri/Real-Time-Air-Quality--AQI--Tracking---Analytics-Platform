"""Glue 4.0 batch job aqi-etl-aggregate: Curated zone -> Analytical zone.

AWS port of pipeline/stage3_prepare.py section 6. Reads s3://<curated>/station_hour/ (written by aqi-etl-clean)
and writes three summary tables as Parquet (overwrite, one file each):
  s3://<analytical>/city_daily/       per city and day
  s3://<analytical>/city_hourly/      per city and hour of day
  s3://<analytical>/station_profile/  per station

Report: printed to the job log and written to s3://<artifacts>/reports/etl_aggregate_report.json

Job arguments: --RAW_BUCKET --CURATED_BUCKET --ANALYTICAL_BUCKET (required), --ARTIFACTS_BUCKET (optional; falls
back to the bucket of --TempDir).
"""
import json
import sys

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

# Inlined from pipeline/common.py (Glue cannot import the local package)
AQI_CATEGORIES = [(50, "Good"), (100, "Satisfactory"), (200, "Moderate"),
                  (300, "Poor"), (400, "Very Poor"), (10_000, "Severe")]


def aqi_category_expr(col_name="AQI"):
    """SQL CASE expression mapping an AQI value to its CPCB category."""
    cases = " ".join(f"WHEN {col_name} <= {hi} THEN '{label}'" for hi, label in AQI_CATEGORIES)
    return f"CASE WHEN {col_name} IS NULL THEN NULL {cases} END"


def optional_arg(name):
    flag = f"--{name}"
    return getResolvedOptions(sys.argv, [name])[name] if flag in sys.argv else None


args = getResolvedOptions(sys.argv, ["JOB_NAME", "RAW_BUCKET", "CURATED_BUCKET", "ANALYTICAL_BUCKET"])
artifacts_bucket = optional_arg("ARTIFACTS_BUCKET")
if not artifacts_bucket:
    temp_dir = optional_arg("TempDir") or ""
    artifacts_bucket = temp_dir.replace("s3://", "").split("/")[0] or None

CURATED = f"s3://{args['CURATED_BUCKET']}"
ANALYTICAL = f"s3://{args['ANALYTICAL_BUCKET']}"

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)
spark.conf.set("spark.sql.session.timeZone", "UTC")      # same as etl_clean.py (wall-clock timestamps)
spark.conf.set("spark.sql.shuffle.partitions", "16")

report = {"job": args["JOB_NAME"], "input": f"{CURATED}/station_hour/"}
curated = spark.read.parquet(f"{CURATED}/station_hour")
report["curated_records"] = curated.count()

POLS = ["pm2_5", "pm10", "no2", "so2", "co", "o3", "nh3"]

city_daily = (curated.groupBy("city", "state", "date", "year", "month", "season", "is_lockdown")
              .agg(*[F.round(F.avg(c), 2).alias(c) for c in POLS],
                   F.round(F.avg("aqi"), 1).alias("aqi"),
                   F.max("aqi").alias("max_aqi"),
                   F.countDistinct("station_id").alias("stations"),
                   F.count("*").alias("readings"))
              .withColumn("aqi_category", F.expr(aqi_category_expr("aqi"))))

city_hourly = (curated.groupBy("city", "hour")
               .agg(F.round(F.avg("pm2_5"), 2).alias("pm2_5"), F.round(F.avg("aqi"), 1).alias("aqi"),
                    F.count("*").alias("readings")))

station_profile = (curated.groupBy("station_id", "city", "state")
                   .agg(*[F.round(F.avg(c), 2).alias(c) for c in POLS],
                        F.round(F.avg("aqi"), 1).alias("aqi"),
                        F.round(F.avg(F.col("aqi_category").isin("Very Poor", "Severe").cast("double")) * 100, 2)
                         .alias("pct_hazardous_hours"),
                        F.round(F.avg(F.when(F.col("season") == "Winter", F.col("pm2_5"))) /
                                F.avg(F.when(F.col("season") == "Monsoon", F.col("pm2_5"))), 2)
                         .alias("winter_monsoon_pm25_ratio"),
                        F.count("*").alias("readings"),
                        F.min("date").alias("first_date"), F.max("date").alias("last_date")))

for name, table in [("city_daily", city_daily), ("city_hourly", city_hourly),
                    ("station_profile", station_profile)]:
    path = f"{ANALYTICAL}/{name}"
    table.coalesce(1).write.mode("overwrite").parquet(path)
    report[f"analytical_{name}_rows"] = spark.read.parquet(path).count()
    report[f"analytical_{name}_columns"] = table.columns
    print(name, report[f"analytical_{name}_rows"])

report_json = json.dumps(report, indent=2, default=str)
print(report_json)
if artifacts_bucket:
    boto3.client("s3").put_object(Bucket=artifacts_bucket, Key="reports/etl_aggregate_report.json",
                                  Body=report_json.encode("utf-8"), ContentType="application/json")
    print(f"Report written to s3://{artifacts_bucket}/reports/etl_aggregate_report.json")

job.commit()
