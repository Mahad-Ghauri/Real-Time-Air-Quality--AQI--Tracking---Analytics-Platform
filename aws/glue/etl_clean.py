"""Glue 4.0 batch job aqi-etl-clean: Raw zone CSV -> Curated zone Parquet.

AWS port of pipeline/stage3_prepare.py sections 1-5 (the "Glue ETL" + "Lambda enrichment" boxes):
  1. RDD API: validate raw lines (map / filter / reduceByKey, count / takeOrdered)
  2. DataFrame API: load with explicit schema, join station metadata
  3. Cleaning: key validation, de-duplication, invalid values -> null, drop empty rows
  4. Enrichment: city/state, date parts, season, AQI category, lockdown flag, dominant pollutant
  5. Write s3://<curated>/station_hour/ (Parquet, partitioned by year, overwrite)

Input : s3://<raw>/batch/station_hour/station_hour.csv, s3://<raw>/batch/stations/stations.csv
Report: printed to the job log and written to s3://<artifacts>/reports/etl_clean_report.json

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
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# ---------------------------------------------------------------- constants (inlined from pipeline/common.py)
POLLUTANTS = ["PM2_5", "PM10", "NO", "NO2", "NOx", "NH3", "CO", "SO2", "O3",
              "Benzene", "Toluene", "Xylene"]
PLAUSIBLE_MAX = {"PM2_5": 1000, "PM10": 1500, "NO": 500, "NO2": 500, "NOx": 600,
                 "NH3": 500, "CO": 100, "SO2": 500, "O3": 500,
                 "Benzene": 500, "Toluene": 500, "Xylene": 500}
NAAQS = {"PM2_5": 60, "PM10": 100, "NO2": 80, "SO2": 80, "CO": 2, "O3": 100, "NH3": 400}
AQI_CATEGORIES = [(50, "Good"), (100, "Satisfactory"), (200, "Moderate"),
                  (300, "Poor"), (400, "Very Poor"), (10_000, "Severe")]


def aqi_category_expr(col_name="AQI"):
    """SQL CASE expression mapping an AQI value to its CPCB category."""
    cases = " ".join(f"WHEN {col_name} <= {hi} THEN '{label}'" for hi, label in AQI_CATEGORIES)
    return f"CASE WHEN {col_name} IS NULL THEN NULL {cases} END"


def optional_arg(name):
    flag = f"--{name}"
    return getResolvedOptions(sys.argv, [name])[name] if flag in sys.argv else None


# ---------------------------------------------------------------- job setup
args = getResolvedOptions(sys.argv, ["JOB_NAME", "RAW_BUCKET", "CURATED_BUCKET", "ANALYTICAL_BUCKET"])
artifacts_bucket = optional_arg("ARTIFACTS_BUCKET")
if not artifacts_bucket:
    temp_dir = optional_arg("TempDir") or ""
    artifacts_bucket = temp_dir.replace("s3://", "").split("/")[0] or None

RAW = f"s3://{args['RAW_BUCKET']}/batch"
CURATED = f"s3://{args['CURATED_BUCKET']}"
STATION_HOUR_CSV = f"{RAW}/station_hour/station_hour.csv"
STATIONS_CSV = f"{RAW}/stations/stations.csv"

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

# UTC session time zone: the Kaggle timestamps are naive local (IST) wall-clock times. Parsing and writing them as
# UTC keeps the wall-clock value unchanged in Parquet, so Athena shows ts exactly as in the CSV and hour/date match.
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
spark.conf.set("spark.sql.shuffle.partitions", "16")
report = {"job": args["JOB_NAME"], "input": STATION_HOUR_CSV}

# ---------------------------------------------------------------- 1. RDD API: validate raw lines
lines = sc.textFile(STATION_HOUR_CSV)
header = lines.first()
data_lines = lines.filter(lambda l: l != header)
EXPECTED_FIELDS = len(header.split(","))


def classify(line):
    parts = line.split(",")
    if len(parts) != EXPECTED_FIELDS:
        return ("bad_field_count", parts)
    if not parts[0] or len(parts[1]) != 19:          # StationId, "YYYY-MM-DD HH:MM:SS"
        return ("bad_key", parts)
    return ("ok", parts)


classified = data_lines.map(classify).cache()
status_counts = dict(classified.map(lambda t: (t[0], 1)).reduceByKey(lambda a, b: a + b).collect())
rows_per_station = (classified.filter(lambda t: t[0] == "ok")
                    .map(lambda t: (t[1][0], 1))
                    .reduceByKey(lambda a, b: a + b))

report["raw_records"] = data_lines.count()
report["rdd_status_counts"] = status_counts
report["stations_in_raw"] = rows_per_station.count()
report["top5_stations_by_records"] = rows_per_station.takeOrdered(5, key=lambda kv: -kv[1])
print(json.dumps(report, indent=2))
classified.unpersist()

# ---------------------------------------------------------------- 2. DataFrame API: explicit schema + stations
schema = StructType([StructField("StationId", StringType()), StructField("Datetime", StringType())]
                    + [StructField(c, DoubleType()) for c in POLLUTANTS + ["AQI"]]
                    + [StructField("AQI_Bucket", StringType())])
df = spark.read.csv(STATION_HOUR_CSV, header=True, schema=schema, mode="PERMISSIVE")

station_schema = StructType([StructField(c, StringType()) for c in
                             ["StationId", "StationName", "City", "State", "Status"]])
stations = (spark.read.csv(STATIONS_CSV, header=True, schema=station_schema)
            .withColumn("StationId", F.regexp_replace("StationId", "﻿", "")))

null_counts = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).first().asDict()
report["null_counts_raw"] = null_counts
print("Null counts per column:", null_counts)

# ---------------------------------------------------------------- 3. Cleaning
df = (df.withColumn("ts", F.to_timestamp("Datetime", "yyyy-MM-dd HH:mm:ss"))
        .filter(F.col("StationId").isNotNull() & F.col("ts").isNotNull()))
report["after_key_validation"] = df.count()

df = df.dropDuplicates(["StationId", "ts"])
report["after_dedup"] = df.count()

invalid_expr = [F.sum(((F.col(c) < 0) | (F.col(c) > PLAUSIBLE_MAX[c])).cast("int")).alias(c) for c in POLLUTANTS]
report["invalid_values_set_to_null"] = df.select(invalid_expr).first().asDict()
for c in POLLUTANTS:
    bad = (F.col(c) < 0) | (F.col(c) > PLAUSIBLE_MAX[c])
    df = df.withColumn(c, F.when(bad, None).otherwise(F.col(c)))
df = df.withColumn("AQI", F.when((F.col("AQI") < 0) | (F.col("AQI") > 1000), None).otherwise(F.col("AQI")))

df = df.filter(F.greatest(*[F.col(c).isNotNull().cast("int") for c in POLLUTANTS]) == 1)
report["after_dropping_empty_rows"] = df.count()

# ---------------------------------------------------------------- 4. Enrichment and derived fields
df = (df.join(F.broadcast(stations.select("StationId", F.col("City").alias("city"),
                                           F.col("State").alias("state"))), "StationId", "left")
        .withColumn("date", F.to_date("ts"))
        .withColumn("year", F.year("ts"))
        .withColumn("month", F.month("ts"))
        .withColumn("hour", F.hour("ts"))
        .withColumn("day_of_week", F.date_format("ts", "E"))
        .withColumn("season", F.when(F.col("month").isin(12, 1, 2), "Winter")
                               .when(F.col("month").isin(3, 4, 5), "Summer")
                               .when(F.col("month").isin(6, 7, 8, 9), "Monsoon")
                               .otherwise("Post-Monsoon"))
        .withColumn("aqi_category", F.expr(aqi_category_expr("AQI")))
        .withColumn("is_lockdown", F.col("date").between("2020-03-25", "2020-05-31")))

ratio_cols = [F.struct((F.col(p) / limit).alias("r"), F.lit(p.replace("PM2_5", "PM2.5")).alias("p"))
              for p, limit in NAAQS.items()]
df = df.withColumn("_max", F.greatest(*[F.when(F.col(p).isNotNull(), s) for p, s in
                                        zip(NAAQS, ratio_cols)]))
df = (df.withColumn("dominant_pollutant", F.col("_max.p"))
        .withColumn("dominant_ratio", F.round(F.col("_max.r"), 2))
        .drop("_max", "Datetime", "AQI_Bucket")
        .withColumnRenamed("StationId", "station_id")
        .withColumnRenamed("AQI", "aqi"))
for c in POLLUTANTS:
    df = df.withColumnRenamed(c, c.lower())

curated = df.select("station_id", "city", "state", "ts", "date", "year", "month", "hour",
                    "day_of_week", "season", *[c.lower() for c in POLLUTANTS], "aqi",
                    "aqi_category", "dominant_pollutant", "dominant_ratio", "is_lockdown")
curated.printSchema()

# ---------------------------------------------------------------- 5. Write the Curated zone
(curated.repartition("year").write.mode("overwrite")
        .partitionBy("year").parquet(f"{CURATED}/station_hour"))
curated = spark.read.parquet(f"{CURATED}/station_hour")
report["output"] = f"{CURATED}/station_hour/"
report["curated_records"] = curated.count()
report["curated_cities"] = curated.select("city").distinct().count()
report["curated_date_range"] = [str(v) for v in curated.agg(F.min("date"), F.max("date")).first()]

# ---------------------------------------------------------------- report
report_json = json.dumps(report, indent=2, default=str)
print(report_json)
if artifacts_bucket:
    boto3.client("s3").put_object(Bucket=artifacts_bucket, Key="reports/etl_clean_report.json",
                                  Body=report_json.encode("utf-8"), ContentType="application/json")
    print(f"Report written to s3://{artifacts_bucket}/reports/etl_clean_report.json")

job.commit()
