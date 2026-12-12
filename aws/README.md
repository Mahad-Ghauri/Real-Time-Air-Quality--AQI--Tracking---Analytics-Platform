# AQI platform on AWS

This folder deploys the project's architecture diagram on real AWS services in **ap-southeast-2 (Sydney)**.
It runs alongside the local Docker build in the repository root, which it does not change. The binding
design (names, stacks, S3 layout, file interfaces) is in [`ARCHITECTURE.md`](ARCHITECTURE.md).

Everything is CloudFormation plus a few bash scripts. Nothing that bills per hour runs by default except
one Kinesis shard. **Always finish a session with `./aws/scripts/teardown.sh`.**

## What each box in the diagram is on AWS

| Diagram box | AWS resource | Defined in |
|---|---|---|
| Producers (Python + Boto3) | `aws/producer/producer.py` replays `station_hour.csv` with boto3 `put_records` | run by `demo_start.sh` |
| Kinesis Data Streams | stream `aqi-stream` (1 shard, provisioned, 24 h retention) | `infra/02-streaming.yaml` |
| Kinesis Firehose | `aqi-raw-firehose` → raw bucket `stream/events/` (GZIP JSON lines) | `infra/02-streaming.yaml` |
| Kinesis Data Analytics | Managed Service for Apache Flink `aqi-window-analytics` (PyFlink): 1-hour tumbling event-time windows per station → analytical `stream/windows/` | `infra/02-streaming.yaml`, `flink/` |
| Lambda (enrichment) | `aqi-enrich-alert`, Kinesis trigger: validate, join station → city, AQI category, severity → curated `stream/enriched/` | `infra/02-streaming.yaml`, `lambda/enrich_alert/` |
| Glue Streaming ETL | `aqi-stream-etl`: Kinesis → cleaned Parquet, curated `stream/readings/` | `infra/02-streaming.yaml`, `glue/stream_etl.py` |
| Glue ETL (batch) | `aqi-etl-clean` (raw CSV → curated Parquet), `aqi-etl-aggregate` (curated → analytical) | `infra/01-datalake.yaml`, `glue/` |
| S3 Raw / Curated / Analytical | `aqi-raw-<account>`, `aqi-curated-<account>`, `aqi-analytical-<account>` (+ `aqi-artifacts-<account>` for code and query results) | `infra/01-datalake.yaml` |
| Glue Crawlers + Data Catalog | crawlers `aqi-crawl-curated`, `aqi-crawl-analytical`, `aqi-crawl-raw-stream`, `aqi-crawl-stream-out` → database `aqi_lake` | `infra/01-datalake.yaml` |
| Lake Formation | deploying role is data-lake admin, the 3 zone buckets are registered, explicit grants to the Glue role | `infra/01-datalake.yaml` |
| Athena | workgroup `aqi-workgroup` + named queries for the 6 analytical questions | `infra/01-datalake.yaml`, `athena/queries.sql` |
| Lambda (Triggers / Orchestration) | `aqi-orchestrator`, run by EventBridge on every Glue job/crawler state change: starts `aqi-etl-aggregate` after `aqi-etl-clean`, starts the crawlers, emails failures and "batch run finished" through SNS, sends `AQI/Pipeline` metrics and a Lake Formation governance report to CloudWatch | `infra/02-streaming.yaml`, `lambda/orchestrator/` |
| Lambda → SNS | topic `aqi-alerts` with your email subscription | `infra/02-streaming.yaml` |
| CloudWatch | dashboard `aqi-platform`, alarms (Lambda errors, iterator age, Firehose failures, alerts raised, pipeline failures), custom namespaces `AQI/Stream` and `AQI/Pipeline` | `infra/02-streaming.yaml` |

Arrows that AWS cannot wire exactly as drawn (for example Firehose → Glue Streaming ETL) are listed with
the reason in [ARCHITECTURE.md](ARCHITECTURE.md#diagram-arrows-how-each-one-is-implemented).
| Grafana | open-source Grafana in Docker with the Athena and CloudWatch data sources | `grafana/` |

### Why Grafana runs in Docker instead of Amazon Managed Grafana

Amazon Managed Grafana is blocked by an AWS-wide service control policy (SCP) on this account type, so
it cannot be created. `aws/grafana/` runs the same tool (open-source Grafana 12) on your laptop and
connects it to the same AWS data: Athena over the Glue Data Catalog for the analytics, and CloudWatch
for live pipeline metrics. The dashboard `AQI Platform Overview (AWS)` mirrors the charts of the local
Dash dashboard (`dashboard/app.py`): city ranking, hour-of-day heatmap, monthly trend, hazardous-hours
share per station, latest stream windows, latest alerts, plus Kinesis, Lambda, Firehose and `AQI/Stream`
metrics. Every panel has a one-line insight in its (i) tooltip.

Grafana never stores AWS keys. `start.sh` runs `aws/grafana/cred_server.py`, a credential endpoint on
`127.0.0.1:9911` protected by a random token, and Grafana's AWS SDK fetches short-lived credentials from
it, renewing them before they expire. Grafana keeps working for as long as your `aws login --profile aqi`
session is valid. `aws/grafana/.env` (permissions 600, gitignored) holds only the region, the endpoint
token and the Grafana admin password.

## Prerequisites

| Tool | Check | Notes |
|---|---|---|
| AWS CLI v2 (2.32 or newer, for `aws login`) | `aws --version` | sign in with `aws login --profile aqi` (region ap-southeast-2) |
| Docker Desktop with Compose v2 | `docker compose version` | only for Grafana |
| uv | `uv --version` | runs the producer with `boto3[crt]` (the CRT extra is needed for `aws login` credentials), no global `pip install` |
| python3, zip | `python3 --version` | used by the scripts |
| Your email address | | receives SNS alert emails |

Check your Region in AWS Settings > View all projects > Overview > Additional Info > Region. It must be
ap-southeast-2. Sign in before every session: `aws login --profile aqi`. The scripts use the profile `aqi`;
set `AWS_PROFILE_NAME=other` to use another one.

## Run order

Run everything from the repository root (the scripts also work from any other folder).

| # | Command | What it does | Time |
|---|---|---|---|
| 1 | `ALERT_EMAIL=you@example.com ./aws/scripts/deploy.sh` | packages the Lambda and Flink code, deploys `aqi-datalake`, uploads the Glue scripts and zips to the artifacts bucket, deploys `aqi-streaming` | ~10 min |
| 2 | open the email "AWS Notification - Subscription Confirmation" and click **Confirm subscription** | without this no alert emails arrive | 1 min |
| 3 | `./aws/scripts/upload_data.sh` | uploads `data/raw/station_hour.csv` + `stations.csv` to the raw zone, or a generated sample in `data/sample/` if the Kaggle files are missing (it prints which one) | 1-3 min |
| 4 | `./aws/scripts/run_batch.sh` | Glue clean → Glue aggregate → batch crawlers → the 6 Athena queries; saves `evidence/aws/athena_Q<n>.csv` and job details. `--queries-only` reruns just the queries | ~10 min |
| 5 | `./aws/grafana/start.sh` | starts Grafana at http://localhost:3000 (user `admin`, password in `aws/grafana/.env`) | 1 min |
| 6 | `./aws/scripts/demo_start.sh` | starts Flink and the Glue streaming job (**hourly billing starts**), then replays 1-3 Nov 2019 into Kinesis. Extra producer arguments pass through, e.g. `--speed 8` | 5 min + replay |
| 7 | `./aws/scripts/demo_stop.sh` | waits until Flink has published its window files (Flink only publishes at a checkpoint, up to ~3 min after the last event; `--no-wait` skips this), stops Flink and Glue streaming, then crawls the stream output so Athena and Grafana show it | ~5-8 min |
| 8 | `./aws/scripts/teardown.sh` | stops everything, empties the 4 buckets, deletes both stacks and leftover log groups, verifies nothing is left | ~10 min |

Rerunning `deploy.sh` is safe. After changing only code (Lambda, Flink, Glue scripts) it re-uploads it
and pushes it to the Lambda function and the Flink application, because CloudFormation does not notice
a changed file behind the same S3 key.

Other helpers:

- `./aws/scripts/status.sh`: one-screen status of both stacks and every component.
- `./aws/scripts/cost_check.sh`: account plan and credits, the two budgets (actual vs limit), and anything
  billing per hour right now. Free. `--ce` adds month-to-date cost by service from Cost Explorer (0.01 USD per call).
- `./aws/grafana/stop.sh`: stops Grafana and its local credential endpoint.
- `./aws/scripts/console.sh`: opens the AWS Console already signed in (Sydney, CloudFormation stacks; use "View in Infrastructure Composer" for the architecture diagram).

## Cost

Prices for ap-southeast-2 from the AWS Price List API.

| Resource | Bills | Rate | When |
|---|---|---|---|
| Kinesis `aqi-stream` (1 shard) | per hour while deployed | 0.0184 USD/shard-hour, about 0.44 USD/day | from `deploy.sh` until `teardown.sh` |
| Managed Flink `aqi-window-analytics` | per hour while running | 2 KPU (1 + 1 orchestration) × 0.138 = about 0.28 USD/hour | between `demo_start.sh` and `demo_stop.sh` |
| Glue streaming `aqi-stream-etl` | per hour while running | G.025X × 2 = 0.5 DPU × 0.44 = about 0.22 USD/hour | between `demo_start.sh` and `demo_stop.sh` |
| Glue batch jobs | per run (1-minute minimum) | G.1X × 2 = 2 DPU × 0.44 USD/hour, a few minutes each | `run_batch.sh` |
| Glue crawlers | per run (10-minute minimum) | 0.44 USD/DPU-hour, roughly 0.15 USD per crawl | `run_batch.sh`, `demo_stop.sh` |
| Athena | per data scanned | 5 USD/TB, 1 GB limit per query; Parquet keeps this at fractions of a cent | queries and Grafana panels |
| Lambda, Firehose, SNS, S3, CloudWatch | per use | cents for a demo | while streaming |

**Expected cost of one demo session** (deploy, batch, one hour of streaming, teardown on the same day):
about **1.50 USD**: roughly 0.60 crawlers, 0.50 for one streaming hour, 0.15 batch jobs, 0.10 Kinesis,
0.15 for everything else. It comes out of the credits, not your card.

Two budgets already exist in the account (created separately, kept by `teardown.sh`):

- `aqi-usage`: 100 USD monthly, total usage (covered by the credits).
- `aqi-card-charges`: 1 USD monthly, what would actually reach the card after credits.

Rules:

1. **Always run `./aws/scripts/teardown.sh` at the end of a session.** Even idle, the Kinesis shard costs
   about 13 USD a month.
2. Never leave the demo running: `demo_stop.sh` as soon as you have your screenshots. If in doubt, run
   `cost_check.sh`; it prints a red banner when Flink or a Glue run is active.
3. Grafana panels run Athena queries on every load. Leave auto-refresh off.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `ExpiredToken`, `Unable to locate credentials`, "No valid AWS credentials for profile 'aqi'" | `aws login` sessions are temporary | `aws login --profile aqi`, then rerun the script |
| Grafana panels show a credentials or "expired" error | your `aws login` session ended, or `cred_server.py` is not running | `aws login --profile aqi`, then `./aws/grafana/start.sh` (log: `aws/grafana/.cred_server.log`) |
| Grafana city ranking, hour-of-day and monthly panels are empty | they only show cities with at least 365 days of data, which the 9-month sample dataset doesn't have | load the real Kaggle files into `data/raw/`, then `upload_data.sh` and `run_batch.sh` |
| `teardown.sh` waits on "Must manually delete service-linked role to deregister last S3 location" | Lake Formation keeps the last bucket registration while its service-linked role exists, and that role can't be deleted until recent Athena/Glue sessions expire (up to ~1 hour) | nothing to do: `teardown.sh` retries deleting the role every 2 minutes and then finishes. Nothing left in that state costs money |
| Athena `PERMISSION_DENIED ... AWSServiceRoleForLakeFormationDataAccess ... s3:ListBucket` | a bucket is registered in Lake Formation but missing from the service-linked role's policy (happens if registrations run in parallel; the template now runs them one by one) | `aws lakeformation deregister-resource --resource-arn arn:aws:s3:::<bucket>` then `register-resource --resource-arn arn:aws:s3:::<bucket> --use-service-linked-role` (both with `--profile aqi --region ap-southeast-2`) |
| Grafana panel: "Table not found" / "SCHEMA_NOT_FOUND" | crawlers have not created the table yet | batch tables: `run_batch.sh`; stream tables (`stream_windows`, `enriched_events`): `demo_stop.sh` after a demo |
| Athena or Glue: `AccessDeniedException` / "Insufficient Lake Formation permission(s)" | Lake Formation is checking a principal that has no grant (for example you signed in with a different role than the one that deployed) | redeploy with `deploy.sh` from the same role (it becomes the data-lake admin), or in the Lake Formation console grant your role `DESCRIBE`/`SELECT` on database `aqi_lake` and its tables |
| No alert emails | the SNS subscription is not confirmed (`status.sh` shows `PendingConfirmation`) | find the confirmation email (check spam) and click the link; to resend it, open SNS > Subscriptions in the console, select the pending one and choose **Request confirmation** |
| `demo_start.sh`: Flink falls back to READY | the PyFlink job failed at startup | CloudWatch log group `/aws/kinesis-analytics/aqi-window-analytics` |
| Glue job FAILED | script error or missing input | `run_batch.sh` prints the error; logs in `/aws-glue/jobs/error` (log stream = run id) |
| `teardown.sh`: stack `DELETE_FAILED` | usually a bucket that received new objects | rerun `teardown.sh`; it empties the buckets again |
| Sudden `AccessDenied` on calls that worked before | the project may have hit a spend limit | check AWS Settings > Billing |
| A service "is not available" | account plan | `aws freetier get-account-plan-state --profile aqi --region us-east-1` |
