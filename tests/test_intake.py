"""Exercise the inline Lambda with no AWS credentials, API calls or queue polling."""
import hashlib
import io
import json
import os
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import yaml


class ExistingExecution(Exception):
    pass


class IntakeTests(unittest.TestCase):
    def setUp(self):
        template = Path(__file__).resolve().parents[1] / "infra" / "03-lambda-intake.yaml"
        definition = yaml.load(template.read_text(encoding="utf8"), Loader=yaml.BaseLoader)
        self.assertEqual(definition["Parameters"]["EnableIntake"]["Default"], "false")
        source = definition["Resources"]["IntakeFunction"]["Properties"]["Code"]["ZipFile"]
        self.s3 = Mock()
        self.workflow = Mock()
        self.workflow.exceptions.ExecutionAlreadyExists = ExistingExecution
        clients = {"s3": self.s3, "stepfunctions": self.workflow}
        namespace = {}
        with patch.dict(sys.modules, boto3=SimpleNamespace(client=clients.__getitem__)):
            exec(compile(source, str(template), "exec"), namespace)
        self.handler = namespace["handler"]
        self.record = {
            "eventSource": "aws:s3", "eventName": "ObjectCreated:Put",
            "s3": {"bucket": {"name": "lake"},
                   "object": {"key": "bronze%2Fday1%2Fmanifest.json", "versionId": "v1"}},
        }
        self.body = b'{"batch":"day1","files":{}}'
        self.s3.get_object.side_effect = lambda **kwargs: {"Body": io.BytesIO(self.body)}

    def invoke(self, notification=None):
        if notification is None:
            notification = {"Records": [self.record]}
        message = {"eventSourceARN": "queue", "body": json.dumps(notification)}
        with patch.dict(os.environ, BUCKET="lake", QUEUE_ARN="queue", WORKFLOW="workflow"):
            self.handler({"Records": [message]}, None)

    def test_exact_version_and_stable_execution(self):
        self.invoke()
        self.s3.get_object.assert_called_once_with(
            Bucket="lake", Key="bronze/day1/manifest.json", VersionId="v1")
        digest = hashlib.sha256(self.body).hexdigest()
        self.workflow.start_execution.assert_called_once_with(
            stateMachineArn="workflow", name="day1-"+digest,
            input=json.dumps({"batch":"day1", "digest":digest}, sort_keys=True))
        self.workflow.start_execution.side_effect = ExistingExecution()
        self.invoke()
        first, second = self.workflow.start_execution.call_args_list
        self.assertEqual(first, second)

    def test_s3_test_event(self):
        self.invoke({"Event":"s3:TestEvent"})
        self.s3.get_object.assert_not_called()
        self.workflow.start_execution.assert_not_called()

    def test_bad_key_or_bucket(self):
        for bucket, path in [("other","bronze/day1/manifest.json"),
                             ("lake","bronze/day2/data.csv"), ("lake","bronze/day4/manifest.json")]:
            self.record["s3"]["bucket"]["name"] = bucket
            self.record["s3"]["object"]["key"] = path
            with self.assertRaises(ValueError):
                self.invoke()
        self.s3.get_object.assert_not_called()

    def test_manifest_mismatch(self):
        self.body = b'{"batch":"day2"}'
        with self.assertRaises(ValueError):
            self.invoke()
        self.workflow.start_execution.assert_not_called()

    def test_start_failure_propagates_for_retry(self):
        self.workflow.start_execution.side_effect = RuntimeError("Unavailable")
        with self.assertRaises(RuntimeError):
            self.invoke()

    def test_missing_version(self):
        self.record["s3"]["object"]["versionId"] = "null"
        with self.assertRaises(ValueError):
            self.invoke()
        self.s3.get_object.assert_not_called()
