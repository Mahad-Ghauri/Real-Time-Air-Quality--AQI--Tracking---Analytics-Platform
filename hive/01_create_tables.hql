-- Stage 4 (catalog): register the HDFS Curated and Analytical zones as Hive tables.
-- Replaces AWS Glue Crawlers + Data Catalog in the architecture.
CREATE DATABASE IF NOT EXISTS aqi LOCATION 'hdfs://namenode:8020/user/hive/warehouse/aqi.db';
USE aqi;

DROP TABLE IF EXISTS station_hour;
CREATE EXTERNAL TABLE station_hour (
  station_id STRING, city STRING, state STRING, ts TIMESTAMP, `date` DATE,
  month INT, hour INT, day_of_week STRING, season STRING,
  pm2_5 DOUBLE, pm10 DOUBLE, `no` DOUBLE, no2 DOUBLE, nox DOUBLE, nh3 DOUBLE,
  co DOUBLE, so2 DOUBLE, o3 DOUBLE, benzene DOUBLE, toluene DOUBLE, xylene DOUBLE,
  aqi DOUBLE, aqi_category STRING, dominant_pollutant STRING, dominant_ratio DOUBLE,
  is_lockdown BOOLEAN)
PARTITIONED BY (year INT)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/aqi/curated/station_hour';
MSCK REPAIR TABLE station_hour;

DROP TABLE IF EXISTS city_daily;
CREATE EXTERNAL TABLE city_daily (
  city STRING, state STRING, `date` DATE, year INT, month INT, season STRING,
  is_lockdown BOOLEAN, pm2_5 DOUBLE, pm10 DOUBLE, no2 DOUBLE, so2 DOUBLE, co DOUBLE,
  o3 DOUBLE, nh3 DOUBLE, aqi DOUBLE, max_aqi DOUBLE, stations BIGINT, readings BIGINT,
  aqi_category STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/aqi/analytical/city_daily';

DROP TABLE IF EXISTS station_profile;
CREATE EXTERNAL TABLE station_profile (
  station_id STRING, city STRING, state STRING, pm2_5 DOUBLE, pm10 DOUBLE, no2 DOUBLE,
  so2 DOUBLE, co DOUBLE, o3 DOUBLE, nh3 DOUBLE, aqi DOUBLE, pct_hazardous_hours DOUBLE,
  winter_monsoon_pm25_ratio DOUBLE, readings BIGINT, first_date DATE, last_date DATE)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/aqi/analytical/station_profile';

SHOW TABLES;
SELECT COUNT(*) AS station_hour_rows FROM station_hour;
