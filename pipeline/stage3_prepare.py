# %% [markdown]
# # Stage 3 — Data preparation with Spark
# Replaces **AWS Lambda (enrichment)** and **Glue ETL** in the architecture.
#
# Input: `hdfs:///aqi/raw/station_hour.csv` (Raw zone)
# Output: `hdfs:///aqi/curated/station_hour` (Curated zone, Parquet) and
# summary tables in `hdfs:///aqi/analytical/*` (Analytical zone).
#
# Both Spark APIs are used: the **RDD API** to validate raw lines, and the
# **DataFrame API** to clean, type and enrich the data.

# %%
import json
import sys
sys.path.insert(0, "/home/jovyan/work/pipeline")

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

from common import (RAW, CURATED, ANALYTICAL, POLLUTANTS, PLAUSIBLE_MAX, NAAQS,
                    spark_session, aqi_category_expr, save_evidence)

spark = spark_session("stage3-prepare")
sc = spark.sparkContext
report = {}

# %% [markdown]
# ## 1. RDD API: validate raw lines
# Parse each CSV line, classify it as valid or invalid, and count records per
# station with `map` → `filter` → `reduceByKey` (transformations) and
# `count` / `takeOrdered` (actions).

# %%
lines = sc.textFile(f"{RAW}/station_hour.csv")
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

# %% [markdown]
# ## 2. DataFrame API: load with an explicit schema and join station metadata

# %%
raw_cols = ["StationId", "Datetime", *POLLUTANTS, "AQI", "AQI_Bucket"]
schema = StructType([StructField("StationId", StringType()), StructField("Datetime", StringType())]
                    + [StructField(c, DoubleType()) for c in POLLUTANTS + ["AQI"]]
                    + [StructField("AQI_Bucket", StringType())])
df = spark.read.csv(f"{RAW}/station_hour.csv", header=True, schema=schema, mode="PERMISSIVE")

station_schema = StructType([StructField(c, StringType()) for c in
                             ["StationId", "StationName", "City", "State", "Status"]])
stations = (spark.read.csv(f"{RAW}/stations.csv", header=True, schema=station_schema)
            .withColumn("StationId", F.regexp_replace("StationId", "﻿", "")))

null_counts = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).first().asDict()
report["null_counts_raw"] = null_counts
print("Null counts per column:", null_counts)

# %% [markdown]
# ## 3. Cleaning
# * **Types:** parse `Datetime` into a timestamp; drop rows whose key fields are invalid.
# * **Duplicates:** keep one reading per (station, hour).
# * **Invalid values:** negative readings and readings above a physical maximum become null.
# * **Missing values:** pollutant gaps stay null (no invented values); rows with
#   *no* pollutant reading at all are dropped. AQI is kept only when it is in the valid 0–1000 range.

# %%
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

# %% [markdown]
# ## 4. Enrichment (the "Lambda" step) and derived fields
# * `city`, `state` from the station list
# * `date`, `year`, `month`, `hour`, `day_of_week`, `season` (Indian seasons)
# * `aqi_category` — recomputed from AQI with CPCB bands
# * `dominant_pollutant` — pollutant furthest above its national safe limit (NAAQS)
# * `is_lockdown` — 25 Mar – 31 May 2020

# %%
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

# %% [markdown]
# ## 5. Write the Curated zone (Parquet, partitioned by year)

# %%
(curated.repartition("year").write.mode("overwrite")
        .partitionBy("year").parquet(f"{CURATED}/station_hour"))
curated = spark.read.parquet(f"{CURATED}/station_hour")
report["curated_records"] = curated.count()
report["curated_cities"] = curated.select("city").distinct().count()
report["curated_date_range"] = [str(v) for v in curated.agg(F.min("date"), F.max("date")).first()]
print(json.dumps({k: report[k] for k in ["curated_records", "curated_cities", "curated_date_range"]}, indent=2))

# %% [markdown]
# ## 6. Analytical zone: summary tables for queries, ML and the dashboard

# %%
pol = [c.lower() for c in POLLUTANTS]

city_daily = (curated.groupBy("city", "state", "date", "year", "month", "season", "is_lockdown")
              .agg(*[F.round(F.avg(c), 2).alias(c) for c in ["pm2_5", "pm10", "no2", "so2", "co", "o3", "nh3"]],
                   F.round(F.avg("aqi"), 1).alias("aqi"),
                   F.max("aqi").alias("max_aqi"),
                   F.countDistinct("station_id").alias("stations"),
                   F.count("*").alias("readings"))
              .withColumn("aqi_category", F.expr(aqi_category_expr("aqi"))))

city_hourly = (curated.groupBy("city", "hour")
               .agg(F.round(F.avg("pm2_5"), 2).alias("pm2_5"), F.round(F.avg("aqi"), 1).alias("aqi"),
                    F.count("*").alias("readings")))

station_profile = (curated.groupBy("station_id", "city", "state")
                   .agg(*[F.round(F.avg(c), 2).alias(c) for c in ["pm2_5", "pm10", "no2", "so2", "co", "o3", "nh3"]],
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
    table.coalesce(1).write.mode("overwrite").parquet(f"{ANALYTICAL}/{name}")
    report[f"analytical_{name}_rows"] = spark.read.parquet(f"{ANALYTICAL}/{name}").count()
    print(name, report[f"analytical_{name}_rows"])

# %% [markdown]
# ## 7. Save the preparation report

# %%
save_evidence("stage3_preparation_report.json", json.dumps(report, indent=2, default=str))
print(json.dumps(report, indent=2, default=str))
