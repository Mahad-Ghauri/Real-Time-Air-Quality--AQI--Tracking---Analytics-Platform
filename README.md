# Real-Time Air Quality (AQI) Tracking & Analytics Platform

An end-to-end big data pipeline that takes 2.6 million hourly air-quality readings
from Indian monitoring stations, from raw CSV to a live dashboard. It stores them in
HDFS, cleans them with Spark, queries them with Spark SQL and Hive, serves them from
MongoDB, forecasts next-day AQI with Spark MLlib, and streams live readings through
Kafka to raise pollution alerts.

Built for **CS-323 Big Data Analytics** (Air University, Multan Campus), Track E (IoT).

![Dashboard](docs/dashboard.png)

---

## Contents
1. [Architecture](#architecture)
2. [Dataset and questions](#dataset-and-questions)
3. [Key findings](#key-findings)
4. [Requirements](#requirements)
5. [Quick start](#quick-start)
6. [Running each stage](#running-each-stage)
7. [Project structure](#project-structure)
8. [Services and ports](#services-and-ports)
9. [Troubleshooting](#troubleshooting)
10. [Declaration of tools and AI use](#declaration-of-tools-and-ai-use)
11. [License](#license)

---

## Architecture

The design follows an event-driven AWS data-lake architecture (Kinesis → Glue →
S3 zones → Glue Catalog → Grafana). Each AWS service is implemented with the open-source
tool that does the same job, and everything runs locally in Docker.

The same architecture is also deployed on **real AWS** with the exact services from the
diagram (Kinesis Data Streams, Firehose, Managed Flink, Lambda, Glue ETL and streaming ETL,
S3 zones, Glue Crawlers and Data Catalog, Lake Formation, Athena, SNS, CloudWatch, Grafana).
See [aws/README.md](aws/README.md) for the run order and costs, and
[aws/ARCHITECTURE.md](aws/ARCHITECTURE.md) for how each box maps to an AWS resource.

```mermaid
flowchart LR
    CSV[(station_hour.csv<br/>2.6M rows)] -->|hdfs dfs -put| RAW
    CSV -->|producer.py replay| K[Kafka<br/>topic aqi-stream]

    subgraph HDFS [HDFS data lake]
      RAW[/aqi/raw/] --> CUR[/aqi/curated<br/>Parquet/]
      CUR --> ANA[/aqi/analytical/]
      SEV[/aqi/stream/events/]
    end

    RAW -->|PySpark RDD + DataFrame| CUR
    K --> SS[Spark Structured Streaming<br/>validate · enrich · windows · alerts]
    SS --> SEV
    SS --> M[(MongoDB)]

    CUR --> HIVE[Hive tables<br/>HiveQL Q4–Q6]
    ANA --> HIVE
    CUR --> SQL[Spark SQL<br/>Q1–Q3]
    ANA --> ML[Spark MLlib<br/>GBT forecast · K-Means]
    ANA --> M
    ML --> M
    M --> D[Plotly Dash dashboard]
```

| Architecture layer | AWS service in the design | Implemented with |
|---|---|---|
| Producers | Python + Boto3 | Python Kafka producer (`streaming/producer.py`) |
| Ingestion | Kinesis Data Streams | **Apache Kafka 3.8** (KRaft), topic `aqi-stream` |
| | Kinesis Firehose → S3 Raw | `hdfs dfs -put` (batch) and stream sink to `/aqi/stream/events` |
| Processing | Kinesis Data Analytics | **Spark Structured Streaming**: 6-hour event-time windows per city |
| | Lambda (enrichment) | PySpark: city join, AQI category, dominant pollutant |
| | Glue ETL | **PySpark** cleaning job (RDD + DataFrame APIs) |
| Storage | S3 Raw / Curated / Analytical | **HDFS 3.4**: `/aqi/raw`, `/aqi/curated`, `/aqi/analytical` (2 datanodes, replication 2) |
| Catalog | Glue Crawlers + Data Catalog | **Apache Hive 4** external tables |
| Governance | Lake Formation | HDFS ownership, permissions and replication |
| Alerts | Lambda → SNS | Streaming job → MongoDB `alerts` |
| Monitoring | CloudWatch | MongoDB `stream_metrics` (records, latency per batch) |
| Dashboards | Managed Grafana | **Plotly Dash** |
| Machine learning | — | **Spark MLlib** |

## Dataset and questions

**Dataset:** [Air Quality Data in India (2015–2020)](https://www.kaggle.com/datasets/rohanrao/air-quality-data-in-india),
Central Pollution Control Board readings published on Kaggle by Vopani.

| File | Records | Size |
|---|---|---|
| `station_hour.csv` (main) | 2,589,083 | 210 MB |
| `stations.csv` | 230 | 14 KB |
| `city_hour.csv` | 707,875 | 63 MB |

**Why it is big data (5 Vs):**
- **Volume:** 2.6M hourly records, 12 pollutants each.
- **Velocity:** new readings every hour from 110 stations, which we replay as a live Kafka stream.
- **Variety:** stations measure different pollutant subsets, so 20–80% of values per column are missing.
- **Veracity:** invalid readings (for example AQI > 1000 or negative values) and sensor anomalies need cleaning.
- **Value:** the results support public health alerts and forecasting.

**Analytical questions**
1. Which cities, months and seasons have the most hazardous air?
2. At which hours of the day is pollution worst?
3. Which pollutants drive "Very Poor" and "Severe" air?
4. *(Bonus)* How did the 2020 COVID-19 lockdown change air quality?

| Query | Engine | Question |
|---|---|---|
| Q1 Most hazardous cities | Spark SQL | 1 |
| Q2 Average AQI by season (pivot) | Spark SQL | 1 |
| Q3 Worst/best hour for PM2.5 (window functions) | Spark SQL | 2 |
| Q4 Dominant pollutant in hazardous hours | HiveQL | 3 |
| Q5 Pollutant levels: hazardous vs good hours | HiveQL | 3 |
| Q6 Lockdown 2020 vs same weeks of 2019 | HiveQL | 4 |
| M1–M4 Worst winter days, hazardous days per year, nested hourly profiles, schema flexibility | MongoDB | 1–3 |

## Key findings

All numbers come from the files in [`evidence/`](evidence/).

- **Winter is the hazardous season.** Delhi's average AQI is 344 in winter vs 160 in the
  monsoon. Across the dataset 14.6% of city-days are Very Poor or Severe.
- **Night air is worst.** In Delhi, Lucknow and Patna PM2.5 peaks between 10 PM and
  midnight and is lowest around 5 PM, 1.7–1.9× lower.
- **Particulate matter drives hazardous air.** PM2.5 and PM10 are the dominant pollutant
  in 88% of hazardous hours (Hive Q4).
- **The 2020 lockdown cut AQI sharply.** Delhi fell 44%, Lucknow 45%, Mumbai 27% vs the same
  weeks of 2019 (Hive Q6).
- **Ahmedabad is an outlier.** It ranks first on AQI but only because its single station
  reports CO at 7.4× the safe limit. K-Means isolates this station on its own.
- **Next-day forecast:** the gradient-boosted tree model reaches test RMSE 35.3 / MAE 20.8 /
  R² 0.87 on 2019–2020. That is 15% lower RMSE than the "tomorrow = today" baseline.
- **Streaming:** replaying 1–3 November 2019 (Delhi's public health emergency) raises
  3,354 alerts. Each micro-batch is processed in 1–2 s.

## Requirements

| | Minimum |
|---|---|
| OS | macOS, Linux or Windows with WSL2 |
| Docker | Docker Desktop / Engine with Compose v2 |
| Memory | 16 GB machine; give Docker **10 GB** (Settings → Resources) |
| Disk | ~12 GB for images and data |
| Dataset | Kaggle account to download the CSV files |

No local Java, Hadoop or Spark install is needed: everything runs in containers.

## Quick start

```bash
# 1. Clone
git clone <this-repo-url> aqi-bda && cd aqi-bda

# 2. Download the dataset from Kaggle and unzip it into data/raw/
#    https://www.kaggle.com/datasets/rohanrao/air-quality-data-in-india
ls data/raw    # station_hour.csv  stations.csv  city_hour.csv  ...

# 3. Run the whole batch pipeline (first run builds images: ~10–20 min)
./scripts/run_all.sh

# 4. Open the dashboard
open http://127.0.0.1:8050
```

`run_all.sh` starts the stack, ingests into HDFS, and runs Stages 3 → 6 in order,
then starts the dashboard. Stage 7 (streaming) runs live; see below.

## Running each stage

Every stage can also be run on its own, in this order:

| Stage | Command | Output |
|---|---|---|
| 0 Start stack | `./scripts/00_start.sh` | Containers healthy, HDFS folders, Kafka topic |
| 2 Ingestion (HDFS) | `./scripts/01_ingest_hdfs.sh` | `evidence/stage2_hdfs_ingestion.txt` |
| 3 Preparation | `./scripts/run_stage.sh pipeline/stage3_prepare.py` | `/aqi/curated`, `/aqi/analytical`, `evidence/stage3_preparation_report.json` |
| 4 Spark SQL | `./scripts/run_stage.sh pipeline/stage4_spark_sql.py` | `evidence/stage4_spark_sql_queries.txt` |
| 4 Hive | `./scripts/04_hive.sh` | `evidence/stage4_hive_tables.txt`, `evidence/stage4_hive_queries.txt` |
| 5 MongoDB | `./scripts/run_stage.sh pipeline/stage5_mongodb.py` | `evidence/stage5_mongodb_queries.json` |
| 6 MLlib | `./scripts/run_stage.sh pipeline/stage6_mllib.py` | model in `/aqi/models`, `evidence/stage6_mllib_report.json` |
| 7 Streaming | see below | MongoDB `alerts`, `stream_windows`, `stream_metrics`; HDFS `/aqi/stream` |
| 8 Dashboard | `docker compose --profile dashboard up -d dashboard` | http://127.0.0.1:8050 |

### Stage 7: live streaming demo

Use two terminals:

```bash
# Terminal 1: start the Spark Structured Streaming consumer
./scripts/07_stream.sh job

# Terminal 2: replay readings into Kafka (here: 1–3 Nov 2019, 4 simulated hours per second)
./scripts/07_stream.sh producer --start 2019-11-01 --end 2019-11-04 --speed 4
```

The dashboard's live panel refreshes every 5 seconds and shows new alerts and
city windows as they arrive. To run the demo again from a clean state:
`./scripts/07_stream.sh reset`.

### Notebooks

The pipeline scripts double as Jupyter notebooks (cells are marked with `# %%`).
`python3 scripts/build_notebooks.py` regenerates `notebooks/*.ipynb`. To run them
interactively, open Jupyter at http://127.0.0.1:8888 → `work/notebooks/`.

### Stopping

```bash
./scripts/stop.sh          # stop containers, keep HDFS/Mongo/Kafka data
./scripts/stop.sh --wipe   # stop and delete all data volumes (fresh start)
```

## Project structure

```
├── docker-compose.yml        # HDFS (namenode + 2 datanodes), Hive, Kafka, MongoDB, Spark/Jupyter, Dash
├── docker/spark/             # Spark 3.5 + Jupyter image with Kafka connector jars
├── config/                   # Hadoop and Hive configuration
├── data/raw/                 # dataset (downloaded, not in git)
├── scripts/                  # start/stop, ingestion, Hive runner, run_all, streaming runner
├── pipeline/
│   ├── common.py             # paths, Spark session, AQI rules shared by all stages
│   ├── stage3_prepare.py     # RDD validation, DataFrame cleaning, enrichment, Parquet zones
│   ├── stage4_spark_sql.py   # Q1–Q3
│   ├── stage5_mongodb.py     # MongoDB load + queries
│   └── stage6_mllib.py       # GBT regression + K-Means
├── hive/                     # external tables + HiveQL Q4–Q6
├── streaming/                # Kafka producer + Structured Streaming job
├── dashboard/                # Plotly Dash app
├── notebooks/                # notebook versions of pipeline/
├── evidence/                 # outputs of every stage (for the report)
└── docs/                     # screenshots
```

## Services and ports

| Service | URL / address |
|---|---|
| HDFS NameNode UI | http://localhost:9870 |
| Jupyter (Spark) | http://127.0.0.1:8888 |
| Spark UI (while a job runs) | http://127.0.0.1:4040 |
| HiveServer2 (JDBC) | `jdbc:hive2://localhost:10000` (UI http://localhost:10002) |
| Kafka | `localhost:29092` (from host), `kafka:9092` (inside Docker) |
| MongoDB | `mongodb://localhost:27017`, database `aqi` |
| Dashboard | http://127.0.0.1:8050 |

## Troubleshooting

| Symptom | Fix |
|---|---|
| Containers stay in "Created" on macOS | Docker Desktop file sharing is slow the first time a folder is mounted. Wait a few minutes or restart Docker Desktop and run `./scripts/00_start.sh` again. |
| Hive exits with `HiveServer2 running as process 7` | Recreate it: `docker compose up -d --force-recreate hive` |
| Spark job killed / out of memory | Give Docker at least 10 GB, and stop the dashboard while running Stage 6. |
| `User: root is not allowed to impersonate root` | `config/hadoop.env` must contain the `hadoop.proxyuser.root.*` lines; recreate the namenode. |
| Streaming job shows no batches | It reads from the *latest* offset: start the job first, then the producer. |

## Declaration of tools and AI use

- **Data:** Central Pollution Control Board (CPCB), India, via the Kaggle dataset above.
- **Software:** Apache Hadoop, Hive, Spark, Kafka; MongoDB; Plotly Dash; Docker.
- **AI assistance:** Claude (Anthropic) was used to help design the architecture
  mapping, write pipeline code and draft documentation. All code was run, checked and
  is explained by the project team.

## License

Released under the [MIT License](LICENSE).
