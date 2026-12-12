"""PyFlink app `aqi-window-analytics` (Managed Service for Apache Flink, Flink 1.20).

AWS version of the "Kinesis Data Analytics" box: reads the JSON events from the Kinesis stream
`aqi-stream`, assigns event time from `event_time` with a bounded-out-of-orderness watermark,
and computes tumbling event-time windows (default 1 hour) per station:

    station_id, window_start, window_end, avg_aqi, max_aqi, avg_pm2_5, readings

The results are written as JSON lines to s3://<analytical>/stream/windows/ with the
filesystem connector.

File commits: the filesystem sink writes hidden in-progress part files and only turns them into
visible, finished files when a checkpoint completes. Managed Flink owns the checkpoint settings
(the template keeps CheckpointConfiguration DEFAULT = enabled, every 60 s), so this code does NOT
set checkpointing when it runs there (MSF ignores or rejects app-level checkpoint settings).
For local runs the code enables checkpointing itself (every 30 s). The rolling policy rolls part
files every minute, so finished files appear on S3 roughly 1-2 minutes after a window closes.

Configuration (property group `aqi.properties`):
  - Managed Flink: /etc/flink/application_properties.json (from the template's
    EnvironmentProperties)
  - local runs:    application_properties.local.json next to this file (same format), or the
    path in the AQI_FLINK_PROPERTIES environment variable
  Keys: stream.arn, stream.name, aws.region, source.init.position, output.path,
        window.minutes, watermark.minutes, source.type (kinesis | datagen; datagen is for local
        tests only).
  Set AQI_FLINK_EXPLAIN=1 to print the execution plan instead of running the job.
"""
import glob
import json
import os

from pyflink.table import EnvironmentSettings, TableEnvironment

MSF_PROPERTIES = "/etc/flink/application_properties.json"
HERE = os.path.dirname(os.path.abspath(__file__))
LOCAL_PROPERTIES = os.path.join(HERE, "application_properties.local.json")
PROPERTY_GROUP = "aqi.properties"

# Same limits as pipeline/common.py (PLAUSIBLE_MAX for PM2.5, AQI 0..1000).
PM25_MAX = 1000
AQI_MAX = 1000


def is_managed_flink():
    return os.path.isfile(MSF_PROPERTIES)


def load_properties():
    path = MSF_PROPERTIES if is_managed_flink() else os.environ.get("AQI_FLINK_PROPERTIES",
                                                                   LOCAL_PROPERTIES)
    with open(path) as fh:
        groups = json.load(fh)
    for group in groups:
        if group.get("PropertyGroupId") == PROPERTY_GROUP:
            return dict(group.get("PropertyMap", {}))
    raise KeyError(f"property group {PROPERTY_GROUP!r} not found in {path}")


def source_ddl(props):
    columns = """
        station_id STRING,
        event_time STRING,
        pm2_5      DOUBLE,
        pm10       DOUBLE,
        aqi        DOUBLE,
        ts AS TO_TIMESTAMP(SUBSTRING(event_time FROM 1 FOR 19), 'yyyy-MM-dd HH:mm:ss'),
        WATERMARK FOR ts AS ts - INTERVAL '{wm}' MINUTE
    """.format(wm=int(props.get("watermark.minutes", "10")))
    if props.get("source.type", "kinesis") == "datagen":
        # Local plan/test source only: random stations and a monotonically rising event time.
        return f"""
        CREATE TEMPORARY TABLE readings_raw (
            station_id STRING,
            seq        BIGINT,
            pm2_5      DOUBLE,
            pm10       DOUBLE,
            aqi        DOUBLE,
            event_time AS DATE_FORMAT(TIMESTAMPADD(MINUTE, CAST(seq AS INT),
                          TIMESTAMP '2019-11-01 00:00:00'), 'yyyy-MM-dd HH:mm:ss'),
            ts AS TIMESTAMPADD(MINUTE, CAST(seq AS INT), TIMESTAMP '2019-11-01 00:00:00'),
            WATERMARK FOR ts AS ts - INTERVAL '{int(props.get("watermark.minutes", "10"))}' MINUTE
        ) WITH (
            'connector' = 'datagen',
            'rows-per-second' = '50',
            'number-of-rows' = '{int(props.get("datagen.rows", "2000"))}',
            'fields.station_id.length' = '1',
            'fields.seq.kind' = 'sequence',
            'fields.seq.start' = '0',
            'fields.seq.end' = '100000',
            'fields.pm2_5.min' = '0', 'fields.pm2_5.max' = '400',
            'fields.pm10.min' = '0',  'fields.pm10.max' = '600',
            'fields.aqi.min' = '0',   'fields.aqi.max' = '600'
        )"""
    # AWS connector for Flink 1.20 (flink-sql-connector-aws-kinesis-streams 5.1.0-1.20):
    # 'kinesis' table factory backed by the FLIP-27 KinesisStreamsSource.
    return f"""
        CREATE TEMPORARY TABLE readings_raw ({columns}) WITH (
            'connector' = 'kinesis',
            'stream.arn' = '{props["stream.arn"]}',
            'aws.region' = '{props.get("aws.region", "ap-southeast-2")}',
            'source.init.position' = '{props.get("source.init.position", "TRIM_HORIZON")}',
            'format' = 'json',
            'json.ignore-parse-errors' = 'true',
            'json.fail-on-missing-field' = 'false'
        )"""


def sink_ddl(props):
    return f"""
        CREATE TEMPORARY TABLE station_windows (
            station_id   STRING,
            window_start TIMESTAMP(3),
            window_end   TIMESTAMP(3),
            avg_aqi      DOUBLE,
            max_aqi      DOUBLE,
            avg_pm2_5    DOUBLE,
            readings     BIGINT
        ) WITH (
            'connector' = 'filesystem',
            'path' = '{props["output.path"]}',
            'format' = 'json',
            'sink.rolling-policy.file-size' = '8MB',
            'sink.rolling-policy.rollover-interval' = '1 min',
            'sink.rolling-policy.inactivity-interval' = '1 min',
            'sink.rolling-policy.check-interval' = '30 s'
        )"""


# Validation (same rules as the Lambda / Glue job): drop rows without station or event time,
# null out implausible PM2.5 / AQI values so they do not distort the averages.
CLEAN_VIEW = f"""
    CREATE TEMPORARY VIEW readings AS
    SELECT station_id,
           ts,
           CASE WHEN pm2_5 >= 0 AND pm2_5 <= {PM25_MAX} THEN pm2_5 END AS pm2_5,
           CASE WHEN aqi   >= 0 AND aqi   <= {AQI_MAX}  THEN aqi   END AS aqi
    FROM readings_raw
    WHERE station_id IS NOT NULL AND station_id <> '' AND ts IS NOT NULL
"""


def window_insert(props):
    minutes = int(props.get("window.minutes", "60"))
    return f"""
        INSERT INTO station_windows
        SELECT station_id,
               window_start,
               window_end,
               ROUND(AVG(aqi), 1)   AS avg_aqi,
               MAX(aqi)             AS max_aqi,
               ROUND(AVG(pm2_5), 1) AS avg_pm2_5,
               COUNT(*)             AS readings
        FROM TABLE(TUMBLE(TABLE readings, DESCRIPTOR(ts), INTERVAL '{minutes}' MINUTE))
        GROUP BY station_id, window_start, window_end
    """


def build_table_env(props):
    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    conf = t_env.get_config()
    conf.set("table.local-time-zone", "UTC")
    if not is_managed_flink():
        # Local only. On Managed Flink the connector jar comes from the zip's lib/ folder
        # (kinesis.analytics.flink.run.options -> jarfile) and checkpointing is service-managed.
        jars = sorted(glob.glob(os.path.join(HERE, "lib", "*.jar")))
        if jars and props.get("source.type", "kinesis") != "datagen":
            conf.set("pipeline.jars", ";".join(f"file://{j}" for j in jars))
        conf.set("execution.checkpointing.interval", props.get("local.checkpoint.interval", "30 s"))
        conf.set("parallelism.default", "1")
    return t_env


def main():
    props = load_properties()
    t_env = build_table_env(props)
    t_env.execute_sql(source_ddl(props))
    t_env.execute_sql(sink_ddl(props))
    t_env.execute_sql(CLEAN_VIEW)
    insert = window_insert(props)
    if os.environ.get("AQI_FLINK_EXPLAIN") == "1":
        print(t_env.explain_sql(insert))
        return
    result = t_env.execute_sql(insert)
    if not is_managed_flink():
        # Local runs block until the job ends; on Managed Flink the service keeps the job alive.
        result.wait()


if __name__ == "__main__":
    main()
