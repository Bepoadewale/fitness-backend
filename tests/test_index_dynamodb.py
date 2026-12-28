"""Contract tests for the DynamoDB store (serverless-api-data-async-v1)."""

import json
import os
import time
import unittest
from unittest.mock import patch

import index
from tests.test_index import FakeS3, FakeSqs


class ConditionalCheckFailed(Exception):
    def __init__(self):
        super().__init__("conditional check failed")
        self.response = {"Error": {"Code": "ConditionalCheckFailedException"}}


class FakeDynamo:
    """Implements the adapter's conditional writes on a single table keyed by ``id``."""

    def __init__(self):
        self.items = {}
        self.calls = []

    def get_item(self, **request):
        assert request["ConsistentRead"] is True
        item = self.items.get(request["Key"]["id"]["S"])
        return {"Item": json.loads(json.dumps(item))} if item else {}

    def delete_item(self, **request):
        self.items.pop(request["Key"]["id"]["S"], None)

    def put_item(self, **request):
        self.calls.append(("put", request["TableName"]))
        item = request["Item"]
        key = item["id"]["S"]
        current = self.items.get(key)
        condition = request["ConditionExpression"]
        if condition == "attribute_not_exists(id)":
            if current:
                raise ConditionalCheckFailed()
        elif condition == "attribute_not_exists(id) OR payload_sha256 = :digest":
            if current and current["payload_sha256"] != request["ExpressionAttributeValues"][":digest"]:
                raise ConditionalCheckFailed()
        else:
            raise AssertionError(condition)
        self.items[key] = item

    def update_item(self, **request):
        key = request["Key"]["id"]["S"]
        values = request["ExpressionAttributeValues"]
        current = self.items.get(key)
        if "lease_until = :lease" in request["UpdateExpression"]:
            allowed = current is None or (
                current["request_sha256"]["S"] == values[":digest"]["S"]
                and current["status"]["S"] != "complete"
                and (current["status"]["S"] != "processing" or int(current["lease_until"]["N"]) <= int(values[":now"]["N"]))
            )
            if not allowed:
                raise ConditionalCheckFailed()
            item = current or {"id": {"S": key}, "payload": values[":payload"]}
            attempts = int((item.get("attempts") or {"N": "0"})["N"]) + 1
            item.update(status={"S": "processing"}, lease_until=values[":lease"],
                        request_sha256=values[":digest"], attempts={"N": str(attempts)})
            self.items[key] = item
            return {"Attributes": {"attempts": {"N": str(attempts)}}}
        if current is None or current["status"]["S"] != "processing":
            raise ConditionalCheckFailed()
        current.update(status={"S": "complete"}, result=values[":result"])
        current.pop("lease_until", None)
        return {}


class DynamoAdapterTests(unittest.TestCase):
    def setUp(self):
        self.db = FakeDynamo()
        self.s3 = FakeS3()
        self.sqs = FakeSqs()
        clients = {"dynamodb": self.db, "s3": self.s3, "sqs": self.sqs}
        self.client_patch = patch.object(index, "_client", side_effect=clients.__getitem__)
        self.client_patch.start()
        self.env_patch = patch.dict(os.environ, {
            "DYNAMODB_TABLE_NAME": "app-table", "UPLOADS_BUCKET_NAME": "private-bucket", "QUEUE_URL": "queue",
        }, clear=False)
        self.env_patch.start()
        for name in ("DATABASE_CLUSTER_ARN", "DATABASE_SECRET_ARN", "DATABASE_NAME"):
            os.environ.pop(name, None)

    def tearDown(self):
        self.client_patch.stop()
        self.env_patch.stop()

    @staticmethod
    def http(method, path, body=None, key="test-key"):
        return {"rawPath": path, "requestContext": {"http": {"method": method}},
                "headers": {"Idempotency-Key": key}, "body": json.dumps(body or {})}

    @staticmethod
    def payload(response):
        return json.loads(response["body"] or "{}")

    def deliver(self, message):
        return index.handler({"Records": [{"body": json.dumps(message)}]}, None)

    def test_health_reads_the_table_without_aurora_configuration(self):
        response = index.handler(self.http("GET", "/health"), None)
        self.assertEqual(response["statusCode"], 200)

    def test_record_roundtrip_idempotency_and_delete(self):
        first = index.handler(self.http("POST", "/records", {"weight": 72}), None)
        self.assertEqual(first["statusCode"], 201)
        record_id = self.payload(first)["id"]
        self.assertIn(f"record#{record_id}", self.db.items)
        same = index.handler(self.http("POST", "/records", {"weight": 72}), None)
        self.assertEqual(same["statusCode"], 201)
        conflict = index.handler(self.http("POST", "/records", {"weight": 73}), None)
        self.assertEqual(conflict["statusCode"], 409)
        read = index.handler(self.http("GET", f"/records/{record_id}"), None)
        self.assertEqual(self.payload(read)["record"], {"weight": 72})
        self.assertEqual(index.handler(self.http("DELETE", f"/records/{record_id}"), None)["statusCode"], 204)
        self.assertEqual(index.handler(self.http("GET", f"/records/{record_id}"), None)["statusCode"], 404)

    def test_job_is_processed_once_and_reported(self):
        queued = index.handler(self.http("POST", "/jobs", {"payload": {"kind": "test"}}), None)
        self.assertEqual(queued["statusCode"], 202)
        message = json.loads(self.sqs.messages[0])
        self.assertEqual(self.deliver(message), {"batchItemFailures": []})
        self.deliver(message)  # duplicate delivery after completion is ignored
        job = self.payload(index.handler(self.http("GET", f"/jobs/{message['job_id']}"), None))
        self.assertEqual(job["status"], "complete")
        self.assertEqual(job["attempts"], 1)
        self.assertEqual(job["result"]["payload"], {"kind": "test"})
        again = index.handler(self.http("POST", "/jobs", {"payload": {"kind": "test"}}), None)
        self.assertEqual(again["statusCode"], 200)
        self.assertEqual(len(self.sqs.messages), 1)

    def test_job_key_reuse_with_different_data_conflicts(self):
        index.handler(self.http("POST", "/jobs", {"payload": {"kind": "a"}}), None)
        conflict = index.handler(self.http("POST", "/jobs", {"payload": {"kind": "b"}}), None)
        self.assertEqual(conflict["statusCode"], 409)

    def test_active_lease_blocks_and_expired_lease_is_reclaimed(self):
        index.handler(self.http("POST", "/jobs", {"payload": {"kind": "test"}, "test_fault": "after_claim_once"}), None)
        message = json.loads(self.sqs.messages[0])
        with self.assertRaises(RuntimeError):
            self.deliver(message)
        with self.assertRaisesRegex(RuntimeError, "leased"):
            self.deliver(message)
        item = self.db.items[f"job#{message['job_id']}"]
        item["lease_until"] = {"N": str(int(time.time()) - 1)}
        self.deliver(message)
        self.assertEqual(item["status"]["S"], "complete")
        self.assertEqual(item["attempts"]["N"], "2")

    def test_post_commit_failure_does_not_reprocess(self):
        index.handler(self.http("POST", "/jobs", {"payload": {"kind": "test"}, "test_fault": "after_commit_once"}), None)
        message = json.loads(self.sqs.messages[0])
        with self.assertRaises(RuntimeError):
            self.deliver(message)
        self.deliver(message)
        item = self.db.items[f"job#{message['job_id']}"]
        self.assertEqual((item["status"]["S"], item["attempts"]["N"]), ("complete", "1"))

    def test_tampered_message_is_rejected(self):
        index.handler(self.http("POST", "/jobs", {"payload": {"kind": "test"}}), None)
        message = json.loads(self.sqs.messages[0])
        message["payload"] = {"kind": "other"}
        with self.assertRaises(ValueError):
            self.deliver(message)


if __name__ == "__main__":
    unittest.main()


class BothDatabasesTests(unittest.TestCase):
    """PostgreSQL and a DynamoDB table (serverless-api-postgres-async-v1 with a table): /items is the table."""

    http = staticmethod(DynamoAdapterTests.http)
    payload = staticmethod(DynamoAdapterTests.payload)
    tearDown = DynamoAdapterTests.tearDown

    def setUp(self):
        DynamoAdapterTests.setUp(self)
        os.environ.update(DATABASE_CLUSTER_ARN="arn:aws:rds:eu-west-1:123456789012:cluster:app-database",
                          DATABASE_SECRET_ARN="arn:aws:secretsmanager:eu-west-1:123456789012:secret:db",
                          DATABASE_NAME="application")

    def test_items_roundtrip_in_the_table(self):
        created = index.handler(self.http("POST", "/items", {"sku": "a-1"}), None)
        self.assertEqual(created["statusCode"], 201)
        item_id = self.payload(created)["id"]
        self.assertIn(f"record#{item_id}", self.db.items)
        read = index.handler(self.http("GET", f"/items/{item_id}"), None)
        self.assertEqual(self.payload(read)["record"], {"sku": "a-1"})
        self.assertEqual(index.handler(self.http("DELETE", f"/items/{item_id}"), None)["statusCode"], 204)
        self.assertEqual(index.handler(self.http("GET", f"/items/{item_id}"), None)["statusCode"], 404)

    def test_records_use_postgres_when_both_are_configured(self):
        self.assertIsInstance(index._store(), index._AuroraStore)
