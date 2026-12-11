"""Shared settings for every pipeline stage (paths, Spark session, AQI rules)."""
import os
from pyspark.sql import SparkSession

HDFS = os.environ.get("HDFS_URI", "hdfs://namenode:8020")
RAW = f"{HDFS}/aqi/raw"
CURATED = f"{HDFS}/aqi/curated"
ANALYTICAL = f"{HDFS}/aqi/analytical"
STREAM = f"{HDFS}/aqi/stream"
CHECKPOINTS = f"{HDFS}/aqi/checkpoints"

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = "aqi"
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = "aqi-stream"

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EVIDENCE_DIR = os.path.join(PROJECT_DIR, "evidence")

POLLUTANTS = ["PM2_5", "PM10", "NO", "NO2", "NOx", "NH3", "CO", "SO2", "O3",
              "Benzene", "Toluene", "Xylene"]

# Physically plausible upper limits; readings above these are sensor errors.
PLAUSIBLE_MAX = {"PM2_5": 1000, "PM10": 1500, "NO": 500, "NO2": 500, "NOx": 600,
                 "NH3": 500, "CO": 100, "SO2": 500, "O3": 500,
                 "Benzene": 500, "Toluene": 500, "Xylene": 500}

# Indian National Ambient Air Quality Standards (24-h "Satisfactory" upper bound).
# Used to find which pollutant is furthest above its safe level.
NAAQS = {"PM2_5": 60, "PM10": 100, "NO2": 80, "SO2": 80, "CO": 2, "O3": 100, "NH3": 400}

# CPCB AQI categories: (upper bound inclusive, label)
AQI_CATEGORIES = [(50, "Good"), (100, "Satisfactory"), (200, "Moderate"),
                  (300, "Poor"), (400, "Very Poor"), (10_000, "Severe")]


def spark_session(app_name: str) -> SparkSession:
    return (SparkSession.builder
            .appName(app_name)
            .master(os.environ.get("SPARK_MASTER", "local[*]"))
            .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "3g"))
            .config("spark.sql.shuffle.partitions", "16")
            .config("spark.sql.session.timeZone", "Asia/Kolkata")
            .config("spark.hadoop.fs.defaultFS", HDFS)
            .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
            .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
            .getOrCreate())


def aqi_category_expr(col_name: str = "AQI") -> str:
    """SQL CASE expression mapping an AQI value to its CPCB category."""
    cases = " ".join(f"WHEN {col_name} <= {hi} THEN '{label}'" for hi, label in AQI_CATEGORIES)
    return f"CASE WHEN {col_name} IS NULL THEN NULL {cases} END"


def save_evidence(name: str, text: str) -> None:
    os.makedirs(EVIDENCE_DIR, exist_ok=True)
    with open(os.path.join(EVIDENCE_DIR, name), "w") as fh:
        fh.write(text)
