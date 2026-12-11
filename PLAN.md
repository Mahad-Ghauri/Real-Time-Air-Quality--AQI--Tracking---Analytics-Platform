# Build Plan: Real-Time AQI Tracking & Analytics Platform

CS-323 Big Data Analytics, Track E (IoT): the AWS architecture rebuilt with the compulsory course tools.

**Status:** draft for review. Nothing has been built yet.

---

## 1. Architecture: AWS box → what we build

| Layer | AWS box in the diagram | Our implementation | Guideline stage |
|---|---|---|---|
| Producers | Python + Boto3 | Python producer (`kafka-python`) replaying CSV rows as live JSON events | 7 |
| Ingestion | Kinesis Data Streams | **Kafka** topic `aqi-stream` | 7 |
| | Kinesis Firehose | Batch loader: CSV → `hdfs dfs -put` + Kafka → HDFS sink (Spark) | 2 |
| Processing | Kinesis Data Analytics | **Spark Structured Streaming**: 10-min windowed city averages | 7 |
| | Lambda (enrichment) | PySpark function: AQI category + city metadata | 3 |
| | Glue Streaming ETL | **PySpark** cleaning job (RDD + DataFrame) | 3 |
| Storage | S3 Raw / Curated / Analytical | **HDFS** `/aqi/raw`, `/aqi/curated`, `/aqi/analytical` | 2 |
| Catalog | Glue Crawlers + Data Catalog | **Hive** Metastore + external tables over HDFS | 4 |
| Governance | Lake Formation | HDFS users, permissions and replication shown | 2 |
| Alerts | Lambda → SNS | Streaming job writes hazardous readings to MongoDB `alerts` | 5, 7 |
| Monitoring | CloudWatch | MongoDB `stream_metrics` collection (per-window counts, latency) | 5 |
| Dashboard | Managed Grafana | **Plotly Dash** dashboard (4+ charts with insight captions) | 8 |
| *(new)* | — | **Spark MLlib**: AQI forecast + K-Means station clusters | 6 |

```
 ┌─────────────┐     ┌──────────────── Kafka (aqi-stream) ────────────────┐
 │ CSV dataset │──►  │ producer.py replays hourly readings as JSON events │
 └──────┬──────┘     └───────┬───────────────────────────┬────────────────┘
        │ hdfs put           │                           │
        ▼                    ▼                           ▼
  HDFS /aqi/raw ◄── stream→HDFS sink        Structured Streaming
        │                                   (windows + enrichment + alerts)
        ▼ PySpark ETL (RDD + DF)                         │
  HDFS /aqi/curated (Parquet)                            ▼
        │                                     MongoDB: alerts, stream_metrics
        ▼ aggregates
  HDFS /aqi/analytical ──► Hive tables ──► HiveQL + Spark SQL queries
        │                                        │
        ├──► MLlib (forecast + K-Means) ─────────┤
        ▼                                        ▼
  MongoDB: city_daily, station_profiles, predictions ──► Plotly Dash dashboard
```

## 2. Dataset

- **Name:** Air Quality Data in India (2015–2020), Kaggle (Vopani), file `station_hour.csv`
- **Size:** about 2.5M hourly rows and about 230 stations (confirm after download). This passes the 500K-record minimum.
- **Columns:** StationId, Datetime, PM2.5, PM10, NO, NO2, NOx, NH3, CO, SO2, O3, Benzene, Toluene, Xylene, AQI, AQI_Bucket; city from `stations.csv`
- **Download:** you download it manually from Kaggle into `data/raw/`; it needs a Kaggle login.

### Analytical questions (Stage 1)
1. Which cities, months and seasons have the most hazardous air?
2. At which hours of the day is pollution worst, and does it differ by city?
3. Which pollutants drive "Severe" and "Very Poor" AQI days?
4. Did air quality change during the 2020 lockdown? *(bonus)*

## 3. Environment (Docker Compose, Intel Mac, 16 GB RAM)

| Container | Image (pinned in compose file) | Memory limit |
|---|---|---|
| namenode + 1 datanode | Hadoop 3.3 | 1 GB + 1 GB |
| hive-metastore (Postgres) + hiveserver2 | Hive 3/4 | 1.5 GB |
| kafka (KRaft, no Zookeeper) | Kafka 3.x | 1 GB |
| mongodb | Mongo 7 | 1 GB |
| jupyter-spark | PySpark 3.5 + Jupyter | 4 GB |
| dashboard | Python + Dash | 0.5 GB |

That's about 10 GB in total. Give Docker Desktop **10–11 GB**. Spark runs in local mode inside the Jupyter container. Replication is set to 1 because there's one datanode; we'll explain this in the evidence and show `setrep`.

## 4. Repository layout

```
BDA Project/
├── README.md                 # run order: examiner reproduces from this alone
├── PLAN.md
├── docker-compose.yml
├── config/                   # hadoop, hive, spark config files
├── data/raw/                 # dataset (not committed)
├── scripts/
│   ├── 00_start.sh           # bring stack up, health checks
│   ├── 01_ingest_hdfs.sh     # Stage 2 + evidence output
│   └── stop.sh
├── notebooks/
│   ├── 01_problem_framing.ipynb
│   ├── 02_ingestion_hdfs.ipynb
│   ├── 03_spark_preparation.ipynb
│   ├── 04_sparksql_hive.ipynb
│   ├── 05_mongodb.ipynb
│   ├── 06_mllib.ipynb
│   └── 07_streaming_kafka.ipynb
├── streaming/
│   ├── producer.py           # Kafka producer (replay)
│   └── stream_job.py         # Structured Streaming consumer
├── hive/queries.hql
├── dashboard/app.py
├── evidence/                 # command outputs + screenshots for the report
└── report/                   # 2-page report, declaration
```

## 5. Build phases

Each phase ends with a check that must pass before moving on.

| # | Phase | What gets built | Check |
|---|---|---|---|
| 0 | **Environment** | docker-compose, configs, start/stop scripts | All containers healthy; `hdfs dfs -ls /`, Hive `show databases`, Kafka topic list, Mongo ping all work |
| 1 | **Smoke test** | 1,000 synthetic AQI rows pushed through every layer | One row visible in HDFS, Hive, Mongo and the dashboard |
| 2 | **Ingestion (Stage 2)** | `01_ingest_hdfs.sh`: put raw CSV, `fsck` blocks, replication, size, `wc -l` | Evidence file saved in `evidence/` |
| 3 | **Preparation (Stage 3)** | Notebook 03: RDD parse/filter/count of invalid rows; DataFrame clean (nulls, dupes, types, outliers); derived `city, date, hour, month, season, aqi_category, dominant_pollutant` | Curated Parquet in HDFS, partitioned by city/year; before/after counts printed |
| 4 | **Querying (Stage 4)** | Hive external tables; Q1–Q3 in Spark SQL, Q4–Q6 in HiveQL, each tagged to a question | 6 queries return results; outputs saved |
| 5 | **NoSQL (Stage 5)** | Load city_daily, station_profiles, alerts into MongoDB; justification paragraph; 3+ queries (`$match/$group`, geo or range filters, `$lookup`) | Queries return meaningful results |
| 6 | **MLlib (Stage 6)** | (a) GBT/RandomForest **regression**: next-day AQI from lagged features, split by date (train ≤ 2019, test 2020); RMSE, MAE, R² vs naive baseline. (b) **K-Means** on station profiles, k chosen by silhouette | Metrics plus written interpretation |
| 7 | **Streaming (Stage 7)** | Producer replays rows into Kafka at a set speed; Structured Streaming does enrichment, 10-min windows and alerts → MongoDB + HDFS | Live demo: alerts appear while the producer runs |
| 8 | **Dashboard (Stage 8)** | Plotly Dash: KPI tiles + 6 charts (city ranking, hourly heatmap, monthly trend, pollutant contribution, forecast vs actual, live alerts) each with a one-line insight | Dashboard answers Q1–Q3 |
| 9 | **Integration (Stage 9)** | README run order; `run_all.sh`; fresh-start rerun from zero | Clean rerun succeeds end to end |
| 10 | **Report & video** | 2-page report skeleton, AI-use declaration, 5-minute video script split by member | Your team fills in and records it |

## 6. Decisions for you to review

1. **Dataset:** India `station_hour.csv`. Option: add a Pakistan source later, but it's unlikely to reach 500K rows.
2. **Dashboard:** Plotly Dash (code, reproducible) instead of Power BI (Windows only, so not practical on a Mac).
3. **NoSQL:** MongoDB (documents fit stations with uneven pollutant sets; good for alerts).
4. **Supervised model:** next-day AQI regression. Not "predict AQI from today's pollutants", because AQI is computed from them and the result would be trivial.
5. **Stage 7:** Kafka streaming (as in the architecture).
6. **Team split:** tell me who owns which phase, so each member can explain their part at the viva.

## 7. Risks

| Risk | Mitigation |
|---|---|
| Docker images for Hadoop/Hive are old or don't start | Pin known-good versions; smoke test in Phase 0 before writing any analysis |
| RAM pressure | Memory limits per container; stop the dashboard/Kafka when not needed |
| Kaggle row count lower than expected | Check in Phase 2; if under 500K, add `city_hour.csv` or another approved source |
| Missing guideline sections 5–7 (deadlines, report format) | Get the full guideline from the instructor |
| AI-use rule | Declare Claude in the report; every member must understand their part |

## 8. Before Phase 0

- Start **Docker Desktop**, then set Settings → Resources → Memory to **10 GB** (the daemon wasn't responding when I checked).
- Download the dataset from Kaggle into `data/raw/`.
