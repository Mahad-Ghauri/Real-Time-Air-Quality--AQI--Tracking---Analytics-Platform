# Real-Time Air Quality (AQI) Tracking & Analytics Platform

An end-to-end big data pipeline that takes 2.6 million hourly air-quality readings
from Indian monitoring stations, from raw CSV to a live dashboard. It stores them in
HDFS, cleans them with Spark, queries them with Spark SQL and Hive, serves them from
MongoDB, forecasts next-day AQI with Spark MLlib, and streams live readings through
Kafka to raise pollution alerts.

The project has two builds of the same architecture:
- **Local build** (Docker, course tools): HDFS, Spark, Hive, Kafka, MongoDB, MLlib, Plotly Dash.
- **AWS build** (`aws/`): the exact services of the architecture diagram, deployed with
  CloudFormation: Kinesis, Firehose, Managed Flink, Lambda, Glue, S3, Lake Formation, Athena,
  SNS, CloudWatch and Grafana.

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
7. [AWS deployment](#aws-deployment)
8. [Project structure](#project-structure)
9. [Services and ports](#services-and-ports)
10. [Troubleshooting](#troubleshooting)
11. [Declaration of tools and AI use](#declaration-of-tools-and-ai-use)
12. [License](#license)

---

## Architecture

The design follows the event-driven AWS data-lake architecture in the project document:

![Required architecture](docs/architecture_required.png)

It is built twice:

1. **Local build:** each AWS service is replaced by the course tool that does the same job,
   and everything runs in Docker (diagram and table below).
2. **AWS build:** the diagram's own services on real AWS. See
   [AWS deployment](#aws-deployment) below.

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

| Architecture layer | Diagram box | Local build | AWS build |
|---|---|---|---|
| Producers | Python + Boto3 | Kafka producer (`streaming/producer.py`) | boto3 producer (`aws/producer/producer.py`) |
| Ingestion | Kinesis Data Streams | **Apache Kafka 3.8** (KRaft), topic `aqi-stream` | Kinesis stream `aqi-stream` |
| | Kinesis Firehose → S3 Raw | `hdfs dfs -put` and stream sink to `/aqi/stream/events` | Firehose `aqi-raw-firehose` → S3 raw zone |
| Processing | Kinesis Data Analytics | **Spark Structured Streaming** windows | Managed Flink `aqi-window-analytics` |
| | Lambda (enrichment) | PySpark: city join, AQI category, dominant pollutant | Lambda `aqi-enrich-alert` |
| | Glue Streaming ETL | Structured Streaming validation | Glue streaming job `aqi-stream-etl` |
| | Glue ETL | **PySpark** cleaning job (RDD + DataFrame APIs) | Glue jobs `aqi-etl-clean`, `aqi-etl-aggregate` |
| Storage | S3 Raw / Curated / Analytical | **HDFS 3.4** `/aqi/raw`, `/aqi/curated`, `/aqi/analytical` | 3 S3 buckets |
| Catalog | Glue Crawlers + Data Catalog | **Apache Hive 4** external tables | 4 Glue crawlers, database `aqi_lake` (+ Athena) |
| Governance | Lake Formation | HDFS ownership, permissions and replication | Lake Formation locations and grants |
| Orchestration | Lambda (Triggers / Orchestration) | `scripts/run_all.sh` | Lambda `aqi-orchestrator` on Glue events (EventBridge) |
| Alerts | Lambda → SNS | Streaming job → MongoDB `alerts` | SNS topic `aqi-alerts` (email) |
| Monitoring | CloudWatch | MongoDB `stream_metrics` | CloudWatch dashboard, 5 alarms, `AQI/Stream` + `AQI/Pipeline` metrics |
| Dashboards | Managed Grafana | **Plotly Dash** | Grafana in Docker (Managed Grafana is blocked on this account) |
| Machine learning | — | **Spark MLlib** | — (local build only) |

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
- **Both builds agree.** The AWS build's Athena queries return the same numbers as the
  local Spark SQL and Hive queries: Ahmedabad first at AQI 343.6, and lockdown drops of
  −44.3% in Delhi and −67.1% in Ahmedabad ([`evidence/aws/`](evidence/aws/)).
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

## AWS deployment

The [`aws/`](aws/) folder deploys the diagram on real AWS, next to the local build (which it
does not change). Everything is defined in two CloudFormation stacks, so it can be created
for a demo and deleted afterwards.

```mermaid
flowchart LR
    P[Python + Boto3<br/>producer.py] --> KDS[Kinesis Data Streams<br/>aqi-stream]
    KDS --> FH[Kinesis Firehose]
    KDS --> FL[Managed Flink<br/>1-hour windows]
    KDS --> LE[Lambda<br/>enrich + alert]
    KDS --> GS[Glue Streaming ETL]
    FH --> RAW[(S3 raw)]
    LE --> CUR[(S3 curated)]
    GS --> CUR
    FL --> ANA[(S3 analytical)]
    RAW -->|Glue ETL clean| CUR -->|Glue ETL aggregate| ANA
    CUR -.-> CR[Glue Crawlers] -.-> CAT[Glue Data Catalog]
    ANA -.-> CR
    LF[Lake Formation] -.-> CAT
    CAT --> ATH[Athena]
    EB[EventBridge<br/>Glue events] --> LO[Lambda<br/>orchestrator]
    LO -.->|start jobs / crawlers| CR
    LO --> SNS[SNS email]
    LE --> SNS
    LO --> CW[CloudWatch]
    LE --> CW
    LF -.->|governance report| CW
    CW --> G[Grafana]
    ATH --> G
```

| Stack | Template | Creates |
|---|---|---|
| `aqi-datalake` | `aws/infra/01-datalake.yaml` | S3 zones, Glue jobs and crawlers, Data Catalog, Lake Formation, Athena |
| `aqi-streaming` | `aws/infra/02-streaming.yaml` | Kinesis, Firehose, both Lambdas, EventBridge rule, SNS, Managed Flink, Glue streaming job, CloudWatch |

**The orchestration Lambda** (`aws/lambda/orchestrator/`) is triggered by EventBridge on every
Glue job and crawler state change. It chains `aqi-etl-clean` → `aqi-etl-aggregate` → crawlers,
emails failures and "batch run finished" through SNS, sends pipeline metrics to CloudWatch, and
logs a Lake Formation governance report after every crawl.

### Running it

Region `ap-southeast-2` (Sydney), AWS CLI profile `aqi`. Full details, costs and troubleshooting
are in [aws/README.md](aws/README.md).

```bash
aws login --profile aqi
./aws/scripts/deploy.sh you@example.com   # both stacks (~10 min); confirm the SNS email
./aws/scripts/upload_data.sh              # dataset → S3 raw zone
./aws/scripts/run_batch.sh                # Glue ETL → crawlers → 6 Athena queries → evidence/aws/
./aws/grafana/start.sh                    # Grafana at http://localhost:3000
./aws/scripts/demo_start.sh               # start Flink + Glue streaming + producer
./aws/scripts/demo_stop.sh                # stop everything billed by the hour
./aws/scripts/teardown.sh                 # delete both stacks and all AWS data
./aws/scripts/status.sh                   # what is deployed;  cost_check.sh: what is billing
```

**Cost:** Flink and the Glue streaming job are created stopped and only run between
`demo_start.sh` and `demo_stop.sh`. A full deploy, batch run and demo costs about 1–2 USD of
credits; tear the stacks down afterwards so nothing keeps billing.

### Differences from the diagram

- **Grafana:** Amazon Managed Grafana is blocked by an AWS service control policy on this
  account type, so the same Grafana software runs in Docker with the Athena and CloudWatch
  data sources.
- **Three arrows are wired differently** because AWS does not support them as drawn: a Glue
  streaming job cannot read from Firehose (it reads the Kinesis stream instead), Managed Flink
  has no built-in Lambda trigger, and Flink's window aggregates go to the analytical zone
  rather than the raw zone. Every arrow is listed in
  [aws/ARCHITECTURE.md](aws/ARCHITECTURE.md#diagram-arrows-how-each-one-is-implemented).
- **Athena** is added to run the analytical queries on the Data Catalog.

### Status

| Part | Status |
|---|---|
| Batch: Glue ETL, crawlers, Athena Q1–Q6 | run on AWS, evidence in [`evidence/aws/`](evidence/aws/) |
| Streaming: Kinesis, Firehose, Flink, Lambda, Glue streaming, SNS, CloudWatch, Grafana | built; demo run and screenshots pending |
| Orchestration Lambda | built and unit-tested; first AWS run pending |
| Stacks | torn down (no ongoing cost) |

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
├── aws/                      # AWS build of the diagram
│   ├── infra/                # CloudFormation: 01-datalake.yaml, 02-streaming.yaml
│   ├── glue/                 # Glue ETL (clean, aggregate) and streaming ETL scripts
│   ├── lambda/               # enrich_alert/ and orchestrator/ (with unit tests)
│   ├── flink/                # PyFlink window job for Managed Flink
│   ├── producer/             # boto3 Kinesis producer
│   ├── athena/               # Q1–Q6 in Athena SQL
│   ├── grafana/              # Grafana in Docker + dashboards
│   ├── scripts/              # deploy, upload, run_batch, demo_start/stop, teardown, status, cost_check
│   ├── README.md             # AWS run order, costs, troubleshooting
│   └── ARCHITECTURE.md       # every diagram box and arrow → AWS resource
├── evidence/                 # outputs of every stage (evidence/aws/ for the AWS build)
└── docs/                     # screenshots and the required architecture diagram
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
| Grafana (AWS build) | http://localhost:3000 |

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
- **AWS:** Kinesis Data Streams, Firehose, Managed Service for Apache Flink, Lambda,
  EventBridge, Glue, S3, Lake Formation, Athena, SNS, CloudWatch, CloudFormation; Grafana.
- **AI assistance:** Claude (Anthropic) was used to help design the architecture
  mapping, write pipeline code and draft documentation. All code was run, checked and
  is explained by the project team.

## License

Released under the [MIT License](LICENSE).
