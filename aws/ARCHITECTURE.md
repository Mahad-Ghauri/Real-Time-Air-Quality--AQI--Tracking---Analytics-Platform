# AWS deployment: shared design contract

![Required architecture (from the project document)](../docs/architecture_required.png)

The required architecture diagram is [docs/architecture_required.png](../docs/architecture_required.png).

The AWS build runs **alongside** the local Docker build (which stays untouched). It implements every box of the
architecture diagram with the real AWS service. Every part below must use exactly these names.

## Fixed environment

| Item | Value |
|---|---|
| Region | `ap-southeast-2` (Sydney). **All** regional resources go here. Never us-east-1 (except Budgets, already done). |
| CLI profile | `aqi` (temporary `aws login` credentials; never write access keys to files) |
| Account | read it at runtime: `aws sts get-caller-identity --query Account --output text --profile aqi` |
| Project prefix | CloudFormation parameter `ProjectName`, default `aqi` |
| IaC | CloudFormation YAML only (no StackSets, no Lambda@Edge, no cross-Region anything) |

## Cost rules (the user has $100 of credits and must not pay anything)

- Nothing that bills per hour may run by default except the single Kinesis shard. Flink and the Glue streaming job are
  created **stopped** and only started by `aws/scripts/demo_start.sh`, and stopped by `demo_stop.sh`.
- Kinesis: 1 shard, PROVISIONED mode, 24 h retention.
- Glue batch jobs: Glue 4.0, `G.1X`, 2 workers, `Timeout: 15` minutes, no job bookmarks needed.
- Glue streaming job: Glue 4.0, `G.025X`, 2 workers (cheapest streaming size), `Timeout` not set (stopped by script).
- Managed Flink: runtime `FLINK-1_20`, parallelism 1, parallelism per KPU 1, autoscaling off, snapshots off.
- CloudWatch: at most 8 custom metrics in total (no per-city/per-station dimensions), at most 1 dashboard, at most 6 alarms.
  Used: 7 metrics (5 `AQI/Stream`, 2 `AQI/Pipeline`), 1 dashboard, 5 alarms.
- S3: lifecycle rule on the artifacts bucket deleting `athena-results/` and `glue-temp/` after 7 days.
- Every bucket: block public access, SSE-S3 encryption, `DeletionPolicy: Delete` (teardown script empties them first).
- Lambda: Python 3.12, 256 MB, timeout 60 s, reserved concurrency not set.

## Stacks

| Order | Stack name | Template | Owns |
|---|---|---|---|
| 1 | `aqi-datalake` | `aws/infra/01-datalake.yaml` | S3 zones, Glue database/crawlers/batch jobs, Glue role, Lake Formation, Athena workgroup + named queries |
| 2 | `aqi-streaming` | `aws/infra/02-streaming.yaml` | Kinesis stream, Firehose, Lambda, SNS, Managed Flink app, Glue streaming job, CloudWatch dashboard + alarms |

Stack 2 imports from stack 1 with `!ImportValue`. Stack 1 exports (export name = `${ProjectName}-<Name>`):

| Export | Value |
|---|---|
| `aqi-RawBucket` | `${ProjectName}-raw-${AWS::AccountId}` |
| `aqi-CuratedBucket` | `${ProjectName}-curated-${AWS::AccountId}` |
| `aqi-AnalyticalBucket` | `${ProjectName}-analytical-${AWS::AccountId}` |
| `aqi-ArtifactsBucket` | `${ProjectName}-artifacts-${AWS::AccountId}` (scripts, Lambda/Flink zips, Athena results, Glue temp) |
| `aqi-GlueDatabase` | `aqi_lake` |
| `aqi-GlueRoleArn` | IAM role used by Glue jobs and crawlers (S3 read/write on all 4 buckets, Kinesis read on the stream, Glue, CloudWatch Logs, Lake Formation GetDataAccess) |
| `aqi-AthenaWorkgroup` | `aqi-workgroup` (results to `s3://<artifacts>/athena-results/`, enforce config, 1 GB scan limit per query) |

Stack 2 exports: `aqi-StreamName` (`aqi-stream`), `aqi-StreamArn`, `aqi-AlertsTopicArn`, `aqi-FlinkAppName`
(`aqi-window-analytics`), `aqi-GlueStreamingJobName` (`aqi-stream-etl`).

## S3 layout

```
s3://aqi-raw-<acct>/
  batch/station_hour/station_hour.csv        # Kaggle file, uploaded by scripts/upload_data.sh
  batch/stations/stations.csv                # Kaggle file
  stream/events/year=YYYY/month=MM/day=DD/   # Firehose from Kinesis, GZIP JSON lines (raw events)
s3://aqi-curated-<acct>/
  station_hour/year=YYYY/                    # Glue batch job etl_clean.py, Parquet (same schema as hive/01_create_tables.hql)
  stream/enriched/year=YYYY/month=MM/day=DD/ # Lambda: enriched events, JSON lines
  stream/readings/                           # Glue streaming job: cleaned events, Parquet, partitioned by ingest date
s3://aqi-analytical-<acct>/
  city_daily/  city_hourly/  station_profile/   # Glue batch job etl_aggregate.py, Parquet (same columns as stage3_prepare.py)
  stream/windows/                               # Managed Flink: windowed aggregates, JSON
s3://aqi-artifacts-<acct>/
  glue-scripts/  lambda/  flink/  athena-results/  glue-temp/
```

## Glue Data Catalog tables (database `aqi_lake`)

Created by crawlers (one crawler per zone, run on demand, no schedule): `station_hour`, `city_daily`, `city_hourly`,
`station_profile` (curated/analytical batch), `raw_events` (raw stream), `enriched_events` (curated stream),
`stream_readings`, `stream_windows`. Column names are lower-case and identical to the local Hive tables.

## Stream event (JSON, one per Kinesis record, partition key = `station_id`)

Same as `streaming/producer.py` `to_event()`:
`{"station_id": "AP001", "event_time": "2019-11-01 13:00:00", "pm2_5": 81.2, "pm10": 120.0, "no": ..., "no2": ...,
"nox": ..., "nh3": ..., "co": ..., "so2": ..., "o3": ..., "benzene": ..., "toluene": ..., "xylene": ..., "aqi": 187.0}`
Missing pollutants are omitted, not null.

## Alert rules (same as streaming/stream_job.py)

`severity = "SEVERE"` if aqi > 400 or pm2_5 > 250; `"VERY_POOR"` if aqi >= 301; else no alert.
AQI categories (CPCB): <=50 Good, <=100 Satisfactory, <=200 Moderate, <=300 Poor, <=400 Very Poor, else Severe.
Validation: pollutant values outside `PLAUSIBLE_MAX` in `pipeline/common.py` or < 0 become null; aqi outside 0..1000 null.

## Architecture box → AWS resource

| Diagram box | Resource |
|---|---|
| Producers (Python + Boto3) | `aws/producer/producer.py` (boto3 `put_records`) |
| Kinesis Data Streams | `aqi-stream` |
| Kinesis Firehose | `aqi-raw-firehose` → raw bucket `stream/events/` |
| Kinesis Data Analytics | Managed Flink `aqi-window-analytics` (PyFlink): 1-hour tumbling event-time windows per station → analytical `stream/windows/` |
| Lambda (enrichment) | `aqi-enrich-alert`, Kinesis trigger: validate, join station→city, AQI category, severity → curated `stream/enriched/` |
| Glue Streaming ETL | `aqi-stream-etl`: Kinesis → cleaned Parquet curated `stream/readings/` |
| Glue ETL (batch) | `aqi-etl-clean` (raw CSV → curated), `aqi-etl-aggregate` (curated → analytical) |
| S3 Raw / Curated / Analytical | the three zone buckets |
| Glue Crawlers + Data Catalog | crawlers `aqi-crawl-curated`, `aqi-crawl-analytical`, `aqi-crawl-raw-stream`, `aqi-crawl-stream-out` |
| Lake Formation | data-lake admin = the deploying role; the 3 zone buckets registered; grants to Glue role |
| Athena | `aqi-workgroup` + named queries (the 6 analytical questions) |
| Lambda (Triggers / Orchestration) | `aqi-orchestrator`, EventBridge rule `aqi-glue-events` (every Glue job/crawler state change of the project): chains `aqi-etl-clean` → `aqi-etl-aggregate` → crawlers, crawls the stream output when `aqi-stream-etl` stops, notifies SNS, EMF metrics `AQI/Pipeline`, Lake Formation governance report to CloudWatch Logs |
| Lambda → SNS | `aqi-alerts` topic, email subscription (parameter `AlertEmail`); hazardous-air alerts from `aqi-enrich-alert`, pipeline notices from `aqi-orchestrator` |
| CloudWatch | dashboard `aqi-platform`, alarms (Lambda errors, iterator age, Firehose failures, alerts raised, pipeline failures), custom namespaces `AQI/Stream` and `AQI/Pipeline` |
| Grafana | Amazon Managed Grafana is blocked by an AWS-wide SCP on this account type, so open-source Grafana runs in Docker (`aws/grafana/`) with the Athena and CloudWatch data sources |

## Diagram arrows: how each one is implemented

Solid arrows are data flow, dashed arrows are control/trigger or metadata flow (see the legend in the
diagram). Where AWS cannot wire an arrow exactly as drawn, the table says why and what does the job.

| Diagram arrow | Implementation | Exact? |
|---|---|---|
| Producers → Kinesis Data Streams | `producer.py` → `put_records` on `aqi-stream` | yes |
| Kinesis Data Streams → Kinesis Data Analytics | Managed Flink reads `aqi-stream` | yes |
| Kinesis Data Streams → Kinesis Firehose | Firehose source = `aqi-stream` | yes |
| Kinesis Data Analytics → S3 data lake | Flink writes 1-hour window aggregates to the **analytical** zone (`stream/windows/`) | partly: the diagram points this arrow at the raw zone; window aggregates are derived data, so they are written to the analytical zone, and the untouched events reach the raw zone through Firehose |
| Kinesis Data Analytics ⇢ Lambda ⇢ Glue Streaming ETL (trigger) | Lambda and the Glue streaming job are both triggered by the same Kinesis stream that Flink reads; the orchestration Lambda crawls the Glue streaming output when the job stops | partly: Managed Flink has no built-in Lambda trigger (it would need a custom sink), and a Glue streaming job can only read Kinesis or Kafka, so Lambda cannot feed it; both are triggered by Kinesis instead |
| Firehose → Glue Streaming ETL | Glue streaming reads `aqi-stream` (the same records Firehose delivers) | partly: a Glue streaming job can only read Kinesis Data Streams or Kafka, not Firehose |
| Glue Streaming ETL → Analytical zone | Glue streaming writes cleaned Parquet to curated `stream/readings/`; Glue batch `aqi-etl-aggregate` builds the analytical tables | partly: cleaned readings are curated data; aggregates come from the batch job |
| Raw → Curated → Analytical | Glue batch jobs `aqi-etl-clean`, `aqi-etl-aggregate`, chained by the orchestration Lambda | yes |
| Curated / Analytical ⇢ Glue Crawlers ⇢ Data Catalog | 4 crawlers → database `aqi_lake`, started by the orchestration Lambda | yes |
| Glue Crawlers ⇢ Lake Formation | zone buckets registered in Lake Formation, grants to the Glue role | yes |
| Lake Formation ⇠⇢ CloudWatch (permissions and governance) | after every crawl the orchestration Lambda logs a Lake Formation report (admins, registered locations, database grants) to CloudWatch Logs; shown on the `aqi-platform` dashboard | yes |
| Lambda (Triggers / Orchestration) → SNS | `aqi-orchestrator` publishes job/crawler failures and "batch run finished" to `aqi-alerts`; `aqi-enrich-alert` publishes hazardous-air alerts to the same topic | yes |
| Lambda (Triggers / Orchestration) → CloudWatch | EMF metrics `AQI/Pipeline` (`PipelineStepsSucceeded`, `PipelineStepsFailed`) + alarm `aqi-pipeline-failures` | yes |
| CloudWatch → Grafana | Grafana CloudWatch data source | yes (open-source Grafana, see the Grafana row above) |

## Lake Formation safety rule

Keep `CreateDatabaseDefaultPermissions` / `CreateTableDefaultPermissions` granting `IAM_ALLOWED_PRINCIPALS` so
IAM-based access keeps working; demonstrate Lake Formation by registering the bucket locations, setting the admin, and
granting explicit database/table permissions to the Glue role. Never leave the lake in a state where the deploying
role or the Glue role loses access.

## File interfaces between parts

| File | Owner | Interface other parts rely on |
|---|---|---|
| `aws/infra/01-datalake.yaml` | datalake | params: `ProjectName`. Exports above. Glue job script locations `s3://<artifacts>/glue-scripts/etl_clean.py`, `etl_aggregate.py` |
| `aws/glue/etl_clean.py`, `aws/glue/etl_aggregate.py` | datalake | job args `--RAW_BUCKET --CURATED_BUCKET --ANALYTICAL_BUCKET` (set as DefaultArguments in the template) |
| `aws/athena/queries.sql` | datalake | the 6 analytical queries, Athena SQL, each preceded by `-- Q<n>: <title>` |
| `aws/scripts/make_sample_data.py` | datalake | `python3 aws/scripts/make_sample_data.py --out data/sample` writes `station_hour.csv` + `stations.csv` in the exact Kaggle schema |
| `aws/infra/02-streaming.yaml` | streaming | params: `ProjectName`, `AlertEmail`, `LambdaCodeKey` (default `lambda/enrich_alert.zip`), `FlinkCodeKey` (default `flink/aqi-flink.zip`). Glue streaming script at `s3://<artifacts>/glue-scripts/stream_etl.py` |
| `aws/lambda/orchestrator/` | streaming | `handler.py` with `handler(event, context)`; boto3 only; deploy script zips it to `lambda/orchestrator.zip` |
| `aws/lambda/enrich_alert/` | streaming | `handler.py` with `handler(event, context)`; no third-party deps (boto3 only); deploy script zips this folder |
| `aws/flink/build.sh` | streaming | builds `aws/flink/build/aqi-flink.zip` (PyFlink app + Kinesis connector jar) |
| `aws/glue/stream_etl.py` | streaming | job args `--STREAM_ARN --CURATED_BUCKET --ARTIFACTS_BUCKET` |
| `aws/producer/producer.py` | streaming | `python3 aws/producer/producer.py --file data/raw/station_hour.csv --start 2019-11-01 --end 2019-11-03 --speed 2 --stream aqi-stream --profile aqi --region ap-southeast-2` |
| `aws/grafana/`, `aws/scripts/*.sh`, `aws/README.md` | ops | scripts call the files above exactly as listed |

Kaggle schemas: `stations.csv` = `StationId,StationName,City,State,Status`;
`station_hour.csv` = `StationId,Datetime,PM2.5,PM10,NO,NO2,NOx,NH3,CO,SO2,O3,Benzene,Toluene,Xylene,AQI,AQI_Bucket`.
The real files go in `data/raw/` (not committed). Sample files go in `data/sample/` (not committed).
