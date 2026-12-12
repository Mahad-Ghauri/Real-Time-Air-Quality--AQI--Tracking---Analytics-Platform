"""Unit tests for the orchestrator handler with a stubbed boto3 (no network, no AWS credentials).

Run:  python3 -m unittest aws/lambda/orchestrator/test_handler.py -v
"""
import importlib
import json
import os
import sys
import types
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
TOPIC = "arn:aws:sns:ap-southeast-2:111122223333:aqi-alerts"


class FakeClientError(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.response = {"Error": {"Code": code}}


def load_handler():
    fake_boto3 = types.ModuleType("boto3")
    fake_boto3.client = mock.MagicMock(side_effect=lambda name, **kw: mock.MagicMock(name=name))
    fake_botocore = types.ModuleType("botocore")
    fake_exceptions = types.ModuleType("botocore.exceptions")
    fake_exceptions.ClientError = FakeClientError
    fake_botocore.exceptions = fake_exceptions
    env = {"PROJECT": "aqi", "ALERTS_TOPIC_ARN": TOPIC, "GLUE_DATABASE": "aqi_lake"}
    with mock.patch.dict(sys.modules, {"boto3": fake_boto3, "botocore": fake_botocore,
                                       "botocore.exceptions": fake_exceptions}), \
            mock.patch.dict(os.environ, env):
        sys.path.insert(0, HERE)
        try:
            sys.modules.pop("handler", None)
            return importlib.import_module("handler")
        finally:
            sys.path.remove(HERE)


def job_event(name, state, message=""):
    return {"detail-type": "Glue Job State Change", "source": "aws.glue",
            "detail": {"jobName": name, "state": state, "jobRunId": "jr_1", "message": message}}


def crawler_event(name, state):
    return {"detail-type": "Glue Crawler State Change", "source": "aws.glue",
            "detail": {"crawlerName": name, "state": state}}


class OrchestratorTest(unittest.TestCase):
    def setUp(self):
        self.h = load_handler()
        self.h.glue = mock.MagicMock()
        self.h.glue.start_job_run.return_value = {"JobRunId": "jr_next"}
        self.h.sns = mock.MagicMock()
        self.h.lakeformation = mock.MagicMock()
        self.h.lakeformation.get_data_lake_settings.return_value = {
            "DataLakeSettings": {"DataLakeAdmins": [{"DataLakePrincipalIdentifier": "arn:admin"}]}}
        self.h.lakeformation.list_resources.return_value = {
            "ResourceInfoList": [{"ResourceArn": "arn:aws:s3:::aqi-raw-1"}]}
        self.h.lakeformation.list_permissions.return_value = {"PrincipalResourcePermissions": []}

    def test_clean_success_starts_aggregate_and_curated_crawler(self):
        out = self.h.handler(job_event("aqi-etl-clean", "SUCCEEDED"), None)
        self.h.glue.start_job_run.assert_called_once_with(JobName="aqi-etl-aggregate")
        self.h.glue.start_crawler.assert_called_once_with(Name="aqi-crawl-curated")
        self.h.sns.publish.assert_not_called()
        self.assertEqual(len(out["actions"]), 2)

    def test_aggregate_success_starts_analytical_crawler(self):
        self.h.handler(job_event("aqi-etl-aggregate", "SUCCEEDED"), None)
        self.h.glue.start_crawler.assert_called_once_with(Name="aqi-crawl-analytical")
        self.h.glue.start_job_run.assert_not_called()

    def test_job_failure_notifies_and_starts_nothing(self):
        self.h.handler(job_event("aqi-etl-clean", "FAILED", "OOM"), None)
        self.h.glue.start_job_run.assert_not_called()
        self.h.sns.publish.assert_called_once()
        kwargs = self.h.sns.publish.call_args.kwargs
        self.assertEqual(kwargs["TopicArn"], TOPIC)
        self.assertIn("FAILED", kwargs["Subject"])
        self.assertIn("OOM", kwargs["Message"])

    def test_stream_job_stopped_is_not_a_failure(self):
        self.h.handler(job_event("aqi-stream-etl", "STOPPED"), None)
        self.h.sns.publish.assert_not_called()
        self.h.glue.start_crawler.assert_called_once_with(Name="aqi-crawl-stream-out")

    def test_running_crawler_is_not_an_error(self):
        self.h.glue.start_crawler.side_effect = FakeClientError("CrawlerRunningException")
        out = self.h.handler(job_event("aqi-etl-aggregate", "SUCCEEDED"), None)
        self.assertIn("already running", out["actions"][0])

    def test_unexpected_glue_error_is_raised(self):
        self.h.glue.start_job_run.side_effect = FakeClientError("AccessDeniedException")
        with self.assertRaises(FakeClientError):
            self.h.handler(job_event("aqi-etl-clean", "SUCCEEDED"), None)

    def test_analytical_crawl_logs_governance_and_notifies_finish(self):
        with mock.patch("builtins.print") as p:
            out = self.h.handler(crawler_event("aqi-crawl-analytical", "Succeeded"), None)
        logged = [json.loads(c.args[0]) for c in p.call_args_list]
        gov = [r for r in logged if r.get("type") == "lake_formation_governance"]
        self.assertEqual(gov[0]["data_lake_admins"], ["arn:admin"])
        self.assertEqual(gov[0]["registered_locations"], ["arn:aws:s3:::aqi-raw-1"])
        emf = [r for r in logged if "_aws" in r]
        self.assertEqual(emf[0]["PipelineStepsSucceeded"], 1)
        self.assertEqual(emf[0]["_aws"]["CloudWatchMetrics"][0]["Namespace"], "AQI/Pipeline")
        self.h.sns.publish.assert_called_once()
        self.assertIn("notified pipeline finished", out["actions"])

    def test_governance_errors_do_not_fail(self):
        self.h.lakeformation.list_permissions.side_effect = FakeClientError("AccessDeniedException")
        with mock.patch("builtins.print"):
            self.h.handler(crawler_event("aqi-crawl-curated", "Succeeded"), None)
        self.h.sns.publish.assert_not_called()

    def test_crawler_failure_notifies(self):
        self.h.handler(crawler_event("aqi-crawl-curated", "Failed"), None)
        self.h.sns.publish.assert_called_once()

    def test_other_projects_and_started_events_are_ignored(self):
        self.assertEqual(self.h.handler(job_event("other-job", "FAILED"), None), {"ignored": True})
        self.assertEqual(self.h.handler({"detail-type": "Something"}, None), {"ignored": True})
        self.h.handler(crawler_event("aqi-crawl-curated", "Started"), None)
        self.h.sns.publish.assert_not_called()
        self.h.glue.start_job_run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
