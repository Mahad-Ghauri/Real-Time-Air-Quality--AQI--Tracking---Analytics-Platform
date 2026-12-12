"""Unit tests for handler.py with a stubbed boto3 (no network, no AWS credentials).

Run:  python3 -m unittest aws/lambda/enrich_alert/test_handler.py -v
"""
import base64
import importlib
import json
import os
import sys
import types
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))


class FakeClientError(Exception):
    pass


class FakeNoSuchKey(Exception):
    pass


def load_handler():
    """Import handler.py with fake boto3/botocore modules so no real client is created."""
    fake_boto3 = types.ModuleType("boto3")
    fake_boto3.client = mock.MagicMock(side_effect=lambda name, **kw: mock.MagicMock(name=name))
    fake_botocore = types.ModuleType("botocore")
    fake_exceptions = types.ModuleType("botocore.exceptions")
    fake_exceptions.ClientError = FakeClientError
    fake_botocore.exceptions = fake_exceptions
    env = {"RAW_BUCKET": "raw-b", "CURATED_BUCKET": "cur-b",
           "ALERTS_TOPIC_ARN": "arn:aws:sns:ap-southeast-2:111122223333:aqi-alerts",
           "STATIONS_KEY": "batch/stations/stations.csv"}
    with mock.patch.dict(sys.modules, {"boto3": fake_boto3, "botocore": fake_botocore,
                                       "botocore.exceptions": fake_exceptions}), \
            mock.patch.dict(os.environ, env):
        sys.path.insert(0, HERE)
        try:
            sys.modules.pop("handler", None)
            module = importlib.import_module("handler")
        finally:
            sys.path.remove(HERE)
    return module


STATIONS_CSV = ("﻿StationId,StationName,City,State,Status\n"
                "AP001,\"Secretariat, Amaravati - APPCB\",Amaravati,Andhra Pradesh,Active\n"
                "DL001,\"Alipur, Delhi - DPCC\",Delhi,Delhi,Active\n").encode("utf-8")


def kinesis_record(payload, seq, raw=None, arrival=1_700_000_000.0):
    data = raw if raw is not None else base64.b64encode(json.dumps(payload).encode()).decode()
    return {"kinesis": {"data": data, "sequenceNumber": seq, "partitionKey": "k",
                        "approximateArrivalTimestamp": arrival},
            "eventSource": "aws:kinesis"}


class HandlerTest(unittest.TestCase):
    def setUp(self):
        self.h = load_handler()
        self.h.s3 = mock.MagicMock()
        self.h.s3.exceptions.NoSuchKey = FakeNoSuchKey
        self.h.s3.get_object.return_value = {"Body": mock.MagicMock(read=lambda: STATIONS_CSV)}
        self.h.sns = mock.MagicMock()
        self.ctx = types.SimpleNamespace(aws_request_id="req-123")

    def run_handler(self, records):
        with mock.patch("builtins.print") as printed:
            result = self.h.handler({"Records": records}, self.ctx)
        emf = [json.loads(c.args[0]) for c in printed.call_args_list if "_aws" in c.args[0]]
        return result, emf

    def written_rows(self):
        body = self.h.s3.put_object.call_args.kwargs["Body"].decode()
        return [json.loads(line) for line in body.splitlines()]

    # ------------------------------------------------------------------ parsing / rules
    def test_parse_stations_handles_bom_and_quotes(self):
        stations = self.h.parse_stations(STATIONS_CSV.decode("utf-8"))
        self.assertEqual(stations["AP001"]["city"], "Amaravati")
        self.assertEqual(stations["AP001"]["station_name"], "Secretariat, Amaravati - APPCB")
        self.assertEqual(stations["DL001"]["state"], "Delhi")

    def test_categories_and_severity(self):
        self.assertEqual(self.h.aqi_category(50), "Good")
        self.assertEqual(self.h.aqi_category(100.5), "Moderate")
        self.assertEqual(self.h.aqi_category(400), "Very Poor")
        self.assertEqual(self.h.aqi_category(401), "Severe")
        self.assertIsNone(self.h.aqi_category(None))
        self.assertEqual(self.h.severity(401, None), "SEVERE")
        self.assertEqual(self.h.severity(100, 251), "SEVERE")
        self.assertEqual(self.h.severity(301, 10), "VERY_POOR")
        self.assertEqual(self.h.severity(400, 250), "VERY_POOR")
        self.assertIsNone(self.h.severity(300, 250))
        self.assertIsNone(self.h.severity(None, None))

    def test_validate_nulls_out_of_range_values(self):
        clean = self.h.validate({"station_id": "AP001", "event_time": "2019-11-01 13:00:00",
                                 "pm2_5": 1200, "pm10": -1, "co": 2.5, "aqi": 1001, "no2": "x"})
        self.assertIsNone(clean["pm2_5"])
        self.assertIsNone(clean["pm10"])
        self.assertIsNone(clean["aqi"])
        self.assertIsNone(clean["no2"])
        self.assertEqual(clean["co"], 2.5)
        self.assertIsNone(clean["so2"])  # missing pollutant -> null
        self.assertIsNone(self.h.validate({"event_time": "2019-11-01 13:00:00"}))
        self.assertIsNone(self.h.validate({"station_id": "AP001", "event_time": "yesterday"}))
        self.assertIsNone(self.h.validate(["not", "a", "dict"]))

    # ------------------------------------------------------------------ handler
    def test_batch_is_enriched_written_once_and_alerts_summarised(self):
        records = [
            kinesis_record({"station_id": "AP001", "event_time": "2019-11-01 13:00:00",
                            "pm2_5": 81.2, "aqi": 187.0}, "1"),
            kinesis_record({"station_id": "DL001", "event_time": "2019-11-01 13:00:00",
                            "pm2_5": 300.0, "pm10": 450.0, "aqi": 456.0}, "2"),
            kinesis_record({"station_id": "XX999", "event_time": "2019-11-01 13:00:00",
                            "aqi": 320.0}, "3"),
            kinesis_record({"event_time": "2019-11-01 13:00:00"}, "4"),  # invalid
        ]
        result, emf = self.run_handler(records)
        self.assertEqual(result, {"batchItemFailures": []})

        self.h.s3.put_object.assert_called_once()
        kwargs = self.h.s3.put_object.call_args.kwargs
        self.assertEqual(kwargs["Bucket"], "cur-b")
        self.assertRegex(kwargs["Key"],
                         r"^stream/enriched/year=\d{4}/month=\d{2}/day=\d{2}/req-123\.json$")
        rows = self.written_rows()
        self.assertEqual(len(rows), 3)
        by_id = {r["station_id"]: r for r in rows}
        self.assertEqual(by_id["AP001"]["city"], "Amaravati")
        self.assertEqual(by_id["AP001"]["aqi_category"], "Moderate")
        self.assertIsNone(by_id["AP001"]["severity"])
        self.assertEqual(by_id["DL001"]["severity"], "SEVERE")
        self.assertEqual(by_id["DL001"]["aqi_category"], "Severe")
        self.assertIsNone(by_id["XX999"]["city"])  # unknown station kept, not dropped
        self.assertEqual(by_id["XX999"]["severity"], "VERY_POOR")
        self.assertIn("ingest_time", by_id["AP001"])
        self.assertEqual(by_id["AP001"]["kinesis_sequence_number"], "1")

        self.h.sns.publish.assert_called_once()
        msg = self.h.sns.publish.call_args.kwargs
        self.assertIn("2 hazardous", msg["Subject"])
        self.assertLessEqual(len(msg["Subject"]), 100)
        self.assertLess(msg["Message"].index("DL001"), msg["Message"].index("XX999"))

        self.assertEqual(len(emf), 1)
        m = emf[0]
        self.assertEqual(m["_aws"]["CloudWatchMetrics"][0]["Namespace"], "AQI/Stream")
        self.assertEqual(m["_aws"]["CloudWatchMetrics"][0]["Dimensions"], [[]])
        self.assertEqual((m["RecordsProcessed"], m["InvalidRecords"], m["AlertsRaised"]), (3, 1, 2))
        self.assertEqual(m["MaxAQI"], 456.0)
        self.assertGreater(m["EndToEndLagSeconds"], 0)
        self.assertLessEqual(len(m["_aws"]["CloudWatchMetrics"][0]["Metrics"]), 8)

    def test_at_most_one_sns_message_with_top_10(self):
        records = [kinesis_record({"station_id": "DL001", "event_time": f"2019-11-01 {h:02d}:00:00",
                                   "aqi": 401.0 + h}, str(h)) for h in range(24)]
        self.run_handler(records)
        self.h.sns.publish.assert_called_once()
        message = self.h.sns.publish.call_args.kwargs["Message"]
        self.assertEqual(message.count("\n- "), 10)
        self.assertIn("and 14 more", message)
        self.assertIn("AQI 424", message)  # the worst one is listed

    def test_undecodable_records_reported_as_batch_item_failures(self):
        records = [kinesis_record(None, "10", raw="!!!not-base64!!!"),
                   kinesis_record(None, "11", raw=base64.b64encode(b"{broken json").decode()),
                   kinesis_record({"station_id": "AP001", "event_time": "2019-11-01 13:00:00",
                                   "aqi": 50.0}, "12")]
        result, _ = self.run_handler(records)
        self.assertEqual(result["batchItemFailures"],
                         [{"itemIdentifier": "10"}, {"itemIdentifier": "11"}])
        self.assertEqual(len(self.written_rows()), 1)
        self.h.sns.publish.assert_not_called()

    def test_stations_loaded_once_per_container(self):
        rec = [kinesis_record({"station_id": "AP001", "event_time": "2019-11-01 13:00:00"}, "1")]
        self.run_handler(rec)
        self.run_handler(rec)
        self.assertEqual(self.h.s3.get_object.call_count, 1)

    def test_missing_stations_file_is_not_fatal_and_retried(self):
        self.h.s3.get_object.side_effect = FakeNoSuchKey()
        rec = [kinesis_record({"station_id": "AP001", "event_time": "2019-11-01 13:00:00"}, "1")]
        result, _ = self.run_handler(rec)
        self.assertEqual(result, {"batchItemFailures": []})
        self.assertIsNone(self.written_rows()[0]["city"])
        self.run_handler(rec)
        self.assertEqual(self.h.s3.get_object.call_count, 2)

    def test_sns_failure_does_not_fail_batch(self):
        self.h.sns.publish.side_effect = FakeClientError("throttled")
        rec = [kinesis_record({"station_id": "AP001", "event_time": "2019-11-01 13:00:00",
                               "aqi": 450.0}, "1")]
        result, emf = self.run_handler(rec)
        self.assertEqual(result, {"batchItemFailures": []})
        self.assertEqual(emf[0]["AlertsRaised"], 1)

    def test_empty_batch_writes_nothing(self):
        result, emf = self.run_handler([])
        self.assertEqual(result, {"batchItemFailures": []})
        self.h.s3.put_object.assert_not_called()
        self.h.s3.get_object.assert_not_called()
        self.assertNotIn("MaxAQI", emf[0])


if __name__ == "__main__":
    unittest.main()
