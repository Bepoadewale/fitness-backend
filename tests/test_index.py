"""Contract tests for the self-contained Lambda workload adapter."""

import base64
import io
import json
import os
import unittest
from unittest.mock import patch

import index


class FakeBody(io.BytesIO):
    pass


class FakeDataApi:
    def __init__(self):
        self.records = {}
        self.jobs = {}
        self.effects = 0

    @staticmethod
    def _cell(value):
        if value is None:
            return {"isNull": True}
        if isinstance(value, bool):
            return {"booleanValue": value}
        if isinstance(value, int):
            return {"longValue": value}
        return {"stringValue": str(value)}

    def execute_statement(self, **request):
        sql = request["sql"]
        params = {item["name"]: item["value"]["stringValue"] for item in request["parameters"]}
        if sql.startswith("CREATE TABLE") or sql == "SELECT 1":
            return {}
        if sql.startswith("INSERT INTO nova_records"):
            current = self.records.get(params["id"])
            if current and current["digest"] != params["digest"]:
                return {"records": []}
            self.records[params["id"]] = {"digest": params["digest"], "payload": params["payload"]}
            return {"records": [[self._cell(params["id"]), self._cell(params["payload"])]]}
        if sql.startswith("SELECT payload::text FROM nova_records"):
            item = self.records.get(params["id"])
            return {"records": [[self._cell(item["payload"])]]} if item else {"records": []}
        if sql.startswith("DELETE FROM nova_records"):
            self.records.pop(params["id"], None)
            return {}
        if sql.startswith("INSERT INTO nova_jobs") and "'queued'" in sql:
            item = self.jobs.get(params["id"])
            if item and item["digest"] != params["digest"]:
                return {"records": []}
            if not item:
                item = {"digest": params["digest"], "payload": params["payload"], "status": "queued", "attempts": 0, "lease": False, "result": None}
                self.jobs[params["id"]] = item
            return {"records": [[self._cell(item["status"]), self._cell(item["result"])]]}
        if sql.startswith("INSERT INTO nova_jobs") and "'processing'" in sql:
            item = self.jobs.get(params["id"])
            if not item or item["digest"] != params["digest"] or item["status"] == "complete" or item["lease"]:
                return {"records": []}
            item.update(status="processing", lease=True, attempts=item["attempts"] + 1)
            return {"records": [[self._cell(item["attempts"])]]}
        if sql.startswith("SELECT status,request_sha256,(lease_until>now())"):
            item = self.jobs.get(params["id"])
            return {"records": [[self._cell(item["status"]), self._cell(item["digest"]), self._cell(item["lease"])]]} if item else {"records": []}
        if sql.startswith("WITH effect AS"):
            item = self.jobs[params["id"]]
            item.update(status="complete", lease=False, result=params["result"])
            self.effects += 1
            return {"records": [[self._cell(params["id"])]]}
        if sql.startswith("SELECT status,attempts,result::text"):
            item = self.jobs.get(params["id"])
            return {"records": [[self._cell(item["status"]), self._cell(item["attempts"]), self._cell(item["result"])]]} if item else {"records": []}
        raise AssertionError(f"unhandled SQL shape: {sql}")


class FakeS3:
    def __init__(self):
        self.objects = {}

    def put_object(self, **request):
        key = request["Key"]
        if key in self.objects:
            raise RuntimeError("conditional object already exists")
        self.objects[key] = {"Body": request["Body"], "Metadata": request["Metadata"], "ContentType": request["ContentType"]}

    def head_object(self, **request):
        return {"Metadata": self.objects[request["Key"]]["Metadata"]}

    def get_object(self, **request):
        return {"Body": FakeBody(self.objects[request["Key"]]["Body"])}

    def delete_object(self, **request):
        self.objects.pop(request["Key"], None)


class FakeSqs:
    def __init__(self):
        self.messages = []

    def send_message(self, **request):
        self.messages.append(request["MessageBody"])


class LambdaAdapterTests(unittest.TestCase):
    def setUp(self):
        self.data = FakeDataApi()
        self.s3 = FakeS3()
        self.sqs = FakeSqs()
        self.clients = {"rds-data": self.data, "s3": self.s3, "sqs": self.sqs}
        self.client_patch = patch.object(index, "_client", side_effect=self.clients.__getitem__)
        self.client_patch.start()
        self.env_patch = patch.dict(os.environ, {
            "DATABASE_CLUSTER_ARN": "cluster", "DATABASE_SECRET_ARN": "secret",
            "DATABASE_NAME": "application", "UPLOADS_BUCKET_NAME": "private-bucket", "QUEUE_URL": "queue",
        })
        self.env_patch.start()
        index._SCHEMA_READY = False

    def tearDown(self):
        self.client_patch.stop()
        self.env_patch.stop()
        index._SCHEMA_READY = False

    @staticmethod
    def http(method, path, body=None, key="test-key"):
        return {"rawPath": path, "requestContext": {"http": {"method": method}},
                "headers": {"Idempotency-Key": key}, "body": json.dumps(body or {})}

    @staticmethod
    def payload(response):
        return json.loads(response["body"] or "{}")

    def test_record_roundtrip_and_idempotency_conflict(self):
        first = index.handler(self.http("POST", "/records", {"weight": 72}), None)
        self.assertEqual(first["statusCode"], 201)
        record_id = self.payload(first)["id"]
        read = index.handler(self.http("GET", f"/records/{record_id}"), None)
        self.assertEqual(self.payload(read)["record"], {"weight": 72})
        conflict = index.handler(self.http("POST", "/records", {"weight": 73}), None)
        self.assertEqual(conflict["statusCode"], 409)

    def test_private_upload_roundtrip_and_same_key_conflict(self):
        first = index.handler(self.http("POST", "/uploads", {"content": "private"}), None)
        object_id = self.payload(first)["id"]
        duplicate = index.handler(self.http("POST", "/uploads", {"content": "private"}), None)
        self.assertEqual(duplicate["statusCode"], 201)
        conflict = index.handler(self.http("POST", "/uploads", {"content": "changed"}), None)
        self.assertEqual(conflict["statusCode"], 409)
        read = index.handler(self.http("GET", f"/uploads/{object_id}"), None)
        self.assertEqual(base64.b64decode(self.payload(read)["content"]), b"private")

    def test_worker_recovers_expired_claim_and_reconciles_duplicate(self):
        queued = index.handler(self.http("POST", "/jobs", {"payload": {"kind": "test"}, "test_fault": "after_claim_once"}), None)
        self.assertEqual(queued["statusCode"], 202)
        message = json.loads(self.sqs.messages[0])
        with self.assertRaises(RuntimeError):
            index.handler({"Records": [{"body": json.dumps(message)}]}, None)
        self.data.jobs[message["job_id"]]["lease"] = False
        index.handler({"Records": [{"body": json.dumps(message)}]}, None)
        index.handler({"Records": [{"body": json.dumps(message)}]}, None)
        self.assertEqual(self.data.jobs[message["job_id"]]["status"], "complete")
        self.assertEqual(self.data.effects, 1)

    def test_post_commit_failure_does_not_duplicate_effect(self):
        index.handler(self.http("POST", "/jobs", {"payload": {"kind": "test"}, "test_fault": "after_commit_once"}), None)
        message = json.loads(self.sqs.messages[0])
        with self.assertRaises(RuntimeError):
            index.handler({"Records": [{"body": json.dumps(message)}]}, None)
        index.handler({"Records": [{"body": json.dumps(message)}]}, None)
        self.assertEqual(self.data.effects, 1)

    def test_job_rejects_payload_that_would_exceed_sqs_limit(self):
        response = index.handler(self.http("POST", "/jobs", {"payload": {"text": "x" * 246_000}}), None)
        self.assertEqual(response["statusCode"], 413)
        self.assertEqual(self.sqs.messages, [])

class CoachTest(unittest.TestCase):
    class FakeBedrock:
        def __init__(self):
            self.requests = []

        def converse(self, **request):
            self.requests.append(request)
            return {"output": {"message": {"content": [{"text": "- Walk 20 minutes daily."}]}},
                    "usage": {"inputTokens": 40, "outputTokens": 9, "totalTokens": 49}}

    def _call(self, body, model="us.amazon.nova-2-lite-v1:0"):
        bedrock = self.FakeBedrock()
        env = {"DYNAMODB_TABLE_NAME": "t", "UPLOADS_BUCKET_NAME": "b", "QUEUE_URL": "q"}
        if model:
            env["BEDROCK_MODEL_ID"] = model
        event = {"rawPath": "/coach", "requestContext": {"http": {"method": "POST"}}, "body": json.dumps(body)}
        with patch.dict(os.environ, env, clear=True), patch.object(index, "_client", lambda name: bedrock):
            return index.handler(event, None), bedrock

    def test_coach_asks_the_granted_model(self):
        response, bedrock = self._call({"goal": "Run a 5k in eight weeks"})
        self.assertEqual(response["statusCode"], 200)
        body = json.loads(response["body"])
        self.assertEqual(body["advice"], "- Walk 20 minutes daily.")
        self.assertEqual(body["usage"], {"inputTokens": 40, "outputTokens": 9})
        self.assertEqual(bedrock.requests[0]["modelId"], "us.amazon.nova-2-lite-v1:0")
        self.assertEqual(bedrock.requests[0]["messages"][0]["content"][0]["text"], "Run a 5k in eight weeks")

    def test_coach_without_model_access_says_so(self):
        response, bedrock = self._call({"goal": "Get stronger"}, model=None)
        self.assertEqual(response["statusCode"], 501)
        self.assertEqual(bedrock.requests, [])

    def test_coach_rejects_an_empty_or_long_goal(self):
        for goal in ("", " ", "x" * 501, 5):
            response, _ = self._call({"goal": goal})
            self.assertEqual(response["statusCode"], 400)

