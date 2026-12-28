"""Small Lambda adapter for the DavDeploy Nova serverless workload profile."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import time
from typing import Any

_CLIENTS: dict[str, Any] = {}
_SCHEMA_READY = False
_MAX_BODY_BYTES = 256 * 1024
_MAX_SQS_MESSAGE_BYTES = 240 * 1024
_ID_PATTERN = re.compile(r"^[a-f0-9]{64}$")
_LEASE_SECONDS = 120


class _IdempotencyConflict(Exception):
    pass


def _client(service: str) -> Any:
    if service not in _CLIENTS:
        import boto3

        _CLIENTS[service] = boto3.client(service)
    return _CLIENTS[service]


def _database() -> tuple[Any, dict[str, str]]:
    names = ("DATABASE_CLUSTER_ARN", "DATABASE_SECRET_ARN", "DATABASE_NAME")
    values = {name: os.getenv(name, "").strip() for name in names}
    if not all(values.values()):
        raise RuntimeError("relational database configuration is incomplete")
    return _client("rds-data"), values


def _execute(sql: str, values: dict[str, Any] | None = None) -> dict[str, Any]:
    client, config = _database()
    parameters = [
        {"name": name, "value": {"stringValue": value if isinstance(value, str) else json.dumps(value)}}
        for name, value in (values or {}).items()
    ]
    return client.execute_statement(
        resourceArn=config["DATABASE_CLUSTER_ARN"], secretArn=config["DATABASE_SECRET_ARN"],
        database=config["DATABASE_NAME"], sql=sql, parameters=parameters,
    )


def _ensure_schema() -> None:
    global _SCHEMA_READY
    if _SCHEMA_READY:
        return
    for sql in (
        "CREATE TABLE IF NOT EXISTS nova_records (id text PRIMARY KEY, payload jsonb NOT NULL, payload_sha256 text NOT NULL, updated_at timestamptz NOT NULL DEFAULT now())",
        "CREATE TABLE IF NOT EXISTS nova_jobs (job_id text PRIMARY KEY, request_sha256 text NOT NULL, payload jsonb NOT NULL, status text NOT NULL, attempts integer NOT NULL DEFAULT 0, lease_until timestamptz, result jsonb, updated_at timestamptz NOT NULL DEFAULT now())",
        "CREATE TABLE IF NOT EXISTS nova_job_effects (job_id text PRIMARY KEY REFERENCES nova_jobs(job_id), result jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now())",
    ):
        _execute(sql)
    _SCHEMA_READY = True


def _cell(value: dict[str, Any]) -> Any:
    for key in ("stringValue", "longValue", "doubleValue", "booleanValue"):
        if key in value:
            return value[key]
    if value.get("isNull"):
        return None
    return None


def _row(record: list[dict[str, Any]]) -> list[Any]:
    return [_cell(cell) for cell in record]


def _json_cell(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value


class _AuroraStore:
    """Relational storage through the Aurora Data API (serverless-api-postgres-async-v1)."""

    def health(self) -> None:
        _ensure_schema()
        _execute("SELECT 1")

    def put_record(self, record_id: str, encoded: str, digest: str) -> Any:
        _ensure_schema()
        rows = _execute(
            "INSERT INTO nova_records (id,payload,payload_sha256) VALUES (:id,CAST(:payload AS jsonb),:digest) "
            "ON CONFLICT (id) DO UPDATE SET updated_at=now() WHERE nova_records.payload_sha256=EXCLUDED.payload_sha256 "
            "RETURNING id,payload::text",
            {"id": record_id, "payload": encoded, "digest": digest},
        ).get("records", [])
        return _json_cell(_row(rows[0])[1]) if rows else None

    def get_record(self, record_id: str) -> tuple[bool, Any]:
        _ensure_schema()
        rows = _execute("SELECT payload::text FROM nova_records WHERE id=:id", {"id": record_id}).get("records", [])
        return (True, _json_cell(_row(rows[0])[0])) if rows else (False, None)

    def delete_record(self, record_id: str) -> None:
        _ensure_schema()
        _execute("DELETE FROM nova_records WHERE id=:id", {"id": record_id})

    def enqueue_job(self, job_id: str, digest: str, encoded: str) -> tuple[str, Any] | None:
        _ensure_schema()
        rows = _execute(
            "INSERT INTO nova_jobs (job_id,request_sha256,payload,status) VALUES (:id,:digest,CAST(:payload AS jsonb),'queued') "
            "ON CONFLICT (job_id) DO UPDATE SET updated_at=now() WHERE nova_jobs.request_sha256=EXCLUDED.request_sha256 "
            "RETURNING status,result::text",
            {"id": job_id, "digest": digest, "payload": encoded},
        ).get("records", [])
        if not rows:
            return None
        status, result = _row(rows[0])
        return status, _json_cell(result)

    def get_job(self, job_id: str) -> tuple[str, Any, Any] | None:
        _ensure_schema()
        rows = _execute("SELECT status,attempts,result::text FROM nova_jobs WHERE job_id=:id", {"id": job_id}).get("records", [])
        if not rows:
            return None
        status, attempts, result = _row(rows[0])
        return status, attempts, _json_cell(result)

    def claim_job(self, job_id: str, digest: str, encoded: str) -> int | None:
        _ensure_schema()
        rows = _execute(
            "INSERT INTO nova_jobs (job_id,request_sha256,payload,status,attempts,lease_until) "
            "VALUES (:id,:digest,CAST(:payload AS jsonb),'processing',1,now()+interval '120 seconds') "
            "ON CONFLICT (job_id) DO UPDATE SET status='processing',attempts=nova_jobs.attempts+1, "
            "lease_until=now()+interval '120 seconds',updated_at=now() WHERE nova_jobs.request_sha256=EXCLUDED.request_sha256 "
            "AND nova_jobs.status<>'complete' AND (nova_jobs.status<>'processing' OR nova_jobs.lease_until<=now()) "
            "RETURNING attempts",
            {"id": job_id, "digest": digest, "payload": encoded},
        ).get("records", [])
        return _row(rows[0])[0] if rows else None

    def claim_state(self, job_id: str) -> tuple[str, str, bool] | None:
        current = _execute("SELECT status,request_sha256,(lease_until>now()) FROM nova_jobs WHERE job_id=:id", {"id": job_id}).get("records", [])
        if not current:
            return None
        status, current_digest, lease_active = _row(current[0])
        return status, current_digest, bool(lease_active)

    def complete_job(self, job_id: str, encoded_result: str) -> None:
        _execute(
            "WITH effect AS (INSERT INTO nova_job_effects (job_id,result) VALUES (:id,CAST(:result AS jsonb)) "
            "ON CONFLICT (job_id) DO UPDATE SET result=EXCLUDED.result RETURNING job_id) "
            "UPDATE nova_jobs SET status='complete',result=CAST(:result AS jsonb),lease_until=NULL,updated_at=now() "
            "WHERE job_id=:id AND status='processing' RETURNING job_id",
            {"id": job_id, "result": encoded_result},
        )


def _conditional_failed(error: Exception) -> bool:
    response = getattr(error, "response", None)
    return isinstance(response, dict) and (response.get("Error") or {}).get("Code") == "ConditionalCheckFailedException"


class _DynamoStore:
    """Single-table storage for serverless-api-data-async-v1 (hash key ``id``).

    Records live under ``record#<id>`` and jobs under ``job#<id>``. Conditional
    writes give the same idempotency and lease rules as the Aurora store.
    """

    def __init__(self, table: str) -> None:
        self.table = table

    def _db(self) -> Any:
        return _client("dynamodb")

    def _get(self, key: str) -> dict[str, Any] | None:
        item = self._db().get_item(TableName=self.table, Key={"id": {"S": key}}, ConsistentRead=True).get("Item")
        return item if isinstance(item, dict) else None

    @staticmethod
    def _s(item: dict[str, Any], name: str) -> Any:
        value = item.get(name) or {}
        if "S" in value:
            return value["S"]
        if "N" in value:
            return int(value["N"])
        return None

    def health(self) -> None:
        self._get("health#probe")

    def put_record(self, record_id: str, encoded: str, digest: str) -> Any:
        try:
            self._db().put_item(
                TableName=self.table,
                Item={"id": {"S": f"record#{record_id}"}, "payload": {"S": encoded}, "payload_sha256": {"S": digest},
                      "updated_at": {"N": str(int(time.time()))}},
                ConditionExpression="attribute_not_exists(id) OR payload_sha256 = :digest",
                ExpressionAttributeValues={":digest": {"S": digest}},
            )
        except Exception as error:
            if _conditional_failed(error):
                return None
            raise
        return json.loads(encoded)

    def get_record(self, record_id: str) -> tuple[bool, Any]:
        item = self._get(f"record#{record_id}")
        return (True, json.loads(self._s(item, "payload"))) if item else (False, None)

    def delete_record(self, record_id: str) -> None:
        self._db().delete_item(TableName=self.table, Key={"id": {"S": f"record#{record_id}"}})

    def enqueue_job(self, job_id: str, digest: str, encoded: str) -> tuple[str, Any] | None:
        try:
            self._db().put_item(
                TableName=self.table,
                Item={"id": {"S": f"job#{job_id}"}, "request_sha256": {"S": digest}, "payload": {"S": encoded},
                      "status": {"S": "queued"}, "attempts": {"N": "0"}},
                ConditionExpression="attribute_not_exists(id)",
            )
            return "queued", None
        except Exception as error:
            if not _conditional_failed(error):
                raise
        item = self._get(f"job#{job_id}")
        if item is None or self._s(item, "request_sha256") != digest:
            return None
        result = self._s(item, "result")
        return self._s(item, "status"), (json.loads(result) if result else None)

    def get_job(self, job_id: str) -> tuple[str, Any, Any] | None:
        item = self._get(f"job#{job_id}")
        if item is None:
            return None
        result = self._s(item, "result")
        return self._s(item, "status"), self._s(item, "attempts"), (json.loads(result) if result else None)

    def claim_job(self, job_id: str, digest: str, encoded: str) -> int | None:
        now = int(time.time())
        try:
            response = self._db().update_item(
                TableName=self.table,
                Key={"id": {"S": f"job#{job_id}"}},
                UpdateExpression=(
                    "SET #status = :processing, lease_until = :lease, request_sha256 = :digest, "
                    "payload = if_not_exists(payload, :payload), attempts = if_not_exists(attempts, :zero) + :one"
                ),
                ConditionExpression=(
                    "attribute_not_exists(id) OR (request_sha256 = :digest AND #status <> :complete "
                    "AND (#status <> :processing OR lease_until <= :now))"
                ),
                ExpressionAttributeNames={"#status": "status"},
                ExpressionAttributeValues={
                    ":processing": {"S": "processing"}, ":complete": {"S": "complete"},
                    ":lease": {"N": str(now + _LEASE_SECONDS)}, ":now": {"N": str(now)},
                    ":digest": {"S": digest}, ":payload": {"S": encoded},
                    ":zero": {"N": "0"}, ":one": {"N": "1"},
                },
                ReturnValues="UPDATED_NEW",
            )
        except Exception as error:
            if _conditional_failed(error):
                return None
            raise
        return int(response["Attributes"]["attempts"]["N"])

    def claim_state(self, job_id: str) -> tuple[str, str, bool] | None:
        item = self._get(f"job#{job_id}")
        if item is None:
            return None
        lease = self._s(item, "lease_until")
        return self._s(item, "status"), self._s(item, "request_sha256"), bool(lease and lease > time.time())

    def complete_job(self, job_id: str, encoded_result: str) -> None:
        try:
            self._db().update_item(
                TableName=self.table,
                Key={"id": {"S": f"job#{job_id}"}},
                UpdateExpression="SET #status = :complete, #result = :result REMOVE lease_until",
                ConditionExpression="#status = :processing",
                ExpressionAttributeNames={"#status": "status", "#result": "result"},
                ExpressionAttributeValues={":complete": {"S": "complete"}, ":processing": {"S": "processing"},
                                           ":result": {"S": encoded_result}},
            )
        except Exception as error:
            if not _conditional_failed(error):
                raise


def _store() -> _AuroraStore | _DynamoStore:
    # With both databases, records and jobs live in PostgreSQL; the table serves /items.
    if os.getenv("DATABASE_CLUSTER_ARN", "").strip():
        return _AuroraStore()
    return _DynamoStore(os.environ["DYNAMODB_TABLE_NAME"].strip())


def _items_store() -> _DynamoStore | None:
    """The DynamoDB table beside PostgreSQL, when the deployment has both."""
    table = os.getenv("DYNAMODB_TABLE_NAME", "").strip()
    return _DynamoStore(table) if table and os.getenv("DATABASE_CLUSTER_ARN", "").strip() else None


def _response(status: int, payload: Any = None) -> dict[str, Any]:
    body = "" if status == 204 else json.dumps(payload or {}, separators=(",", ":"))
    return {"statusCode": status, "headers": {"content-type": "application/json", "cache-control": "no-store"}, "body": body}


def _body(event: dict[str, Any]) -> dict[str, Any]:
    raw = event.get("body") or "{}"
    if event.get("isBase64Encoded") is True:
        raw = base64.b64decode(raw, validate=True).decode("utf-8")
    if not isinstance(raw, str) or len(raw.encode("utf-8")) > _MAX_BODY_BYTES:
        raise ValueError("request body is too large")
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("request body must be a JSON object")
    return value


def _header(event: dict[str, Any], name: str) -> str:
    headers = event.get("headers") or {}
    value = next((v for k, v in headers.items() if str(k).lower() == name.lower()), "")
    if not isinstance(value, str) or not 1 <= len(value) <= 256:
        raise ValueError(f"{name} header is required")
    return value


def _key_id(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


_COACH_SYSTEM = (
    "You are a concise fitness coach. Give a safe, practical plan of at most five short bullet points "
    "for the user's goal. Suggest seeing a professional for pain or medical conditions."
)
_MAX_GOAL_CHARS = 500


def _coach(request: dict[str, Any]) -> dict[str, Any]:
    """Workout advice from the Amazon Bedrock model DavDeploy granted (BEDROCK_MODEL_ID)."""
    model = os.getenv("BEDROCK_MODEL_ID", "").strip()
    if not model:
        return _response(501, {"error": "model access is not configured for this deployment"})
    goal = request.get("goal")
    if not isinstance(goal, str) or not 1 <= len(goal.strip()) <= _MAX_GOAL_CHARS:
        return _response(400, {"error": f"goal must be 1 to {_MAX_GOAL_CHARS} characters"})
    result = _client("bedrock-runtime").converse(
        modelId=model,
        system=[{"text": _COACH_SYSTEM}],
        messages=[{"role": "user", "content": [{"text": goal.strip()}]}],
        inferenceConfig={"maxTokens": 400, "temperature": 0.3},
    )
    text = "".join(
        part.get("text", "") for part in result["output"]["message"]["content"] if isinstance(part, dict)
    ).strip()
    usage = result.get("usage") or {}
    return _response(200, {
        "model": model, "advice": text,
        "usage": {key: usage.get(key) for key in ("inputTokens", "outputTokens")},
    })


def _collection(event: dict[str, Any], method: str, path: str, store: Any) -> dict[str, Any]:
    """The record routes, against one store."""
    if method == "POST" and path == "/records":
        payload = _body(event)
        key = _key_id(_header(event, "Idempotency-Key"))
        encoded = _canonical(payload)
        record = store.put_record(key, encoded, hashlib.sha256(encoded.encode()).hexdigest())
        if record is None:
            return _response(409, {"error": "idempotency key was already used with different record data"})
        return _response(201, {"id": key, "record": record})
    match = re.fullmatch(r"/records/([a-f0-9]{64})", path)
    if match and method == "GET":
        found, record = store.get_record(match[1])
        return _response(200, {"id": match[1], "record": record}) if found else _response(404, {"error": "record not found"})
    if match and method == "DELETE":
        store.delete_record(match[1])
        return _response(204)
    return _response(404, {"error": "not found"})


def _http(event: dict[str, Any]) -> dict[str, Any]:
    context = event.get("requestContext") or {}
    http = context.get("http") or {}
    method = str(http.get("method") or "GET").upper()
    path = str(event.get("rawPath") or "/")
    try:
        store = _store()
        if method == "GET" and path == "/health":
            store.health()
            return _response(200, {"status": "ok"})

        items = _items_store()
        if items is not None and (path == "/items" or path.startswith("/items/")):
            return _collection(event, method, path.replace("/items", "/records", 1), items)

        if method == "POST" and path == "/records":
            payload = _body(event)
            key = _key_id(_header(event, "Idempotency-Key"))
            encoded = _canonical(payload)
            digest = hashlib.sha256(encoded.encode()).hexdigest()
            record = store.put_record(key, encoded, digest)
            if record is None:
                return _response(409, {"error": "idempotency key was already used with different record data"})
            return _response(201, {"id": key, "record": record})

        match = re.fullmatch(r"/records/([a-f0-9]{64})", path)
        if match and method == "GET":
            found, record = store.get_record(match[1])
            return _response(200, {"id": match[1], "record": record}) if found else _response(404, {"error": "record not found"})
        if match and method == "DELETE":
            store.delete_record(match[1])
            return _response(204)

        if method == "POST" and path == "/uploads":
            payload = _body(event)
            content = payload.get("content")
            if not isinstance(content, str):
                return _response(400, {"error": "content must be a string"})
            data = content.encode("utf-8")
            if len(data) > _MAX_BODY_BYTES:
                return _response(413, {"error": "object is too large"})
            object_id = _key_id(_header(event, "Idempotency-Key"))
            digest = hashlib.sha256(data).hexdigest()
            content_type = payload.get("content_type", "text/plain")
            s3 = _client("s3")
            try:
                s3.put_object(
                    Bucket=os.environ["UPLOADS_BUCKET_NAME"], Key=f"objects/{object_id}", Body=data,
                    ContentType=content_type, Metadata={"sha256": digest}, IfNoneMatch="*",
                )
            except Exception:
                existing = s3.head_object(Bucket=os.environ["UPLOADS_BUCKET_NAME"], Key=f"objects/{object_id}")
                if (existing.get("Metadata") or {}).get("sha256") != digest:
                    raise _IdempotencyConflict from None
            return _response(201, {"id": object_id, "sha256": digest})
        match = re.fullmatch(r"/uploads/([a-f0-9]{64})", path)
        if match and method == "GET":
            result = _client("s3").get_object(Bucket=os.environ["UPLOADS_BUCKET_NAME"], Key=f"objects/{match[1]}")
            try:
                data = result["Body"].read(_MAX_BODY_BYTES + 1)
            finally:
                result["Body"].close()
            if len(data) > _MAX_BODY_BYTES:
                return _response(413, {"error": "object is too large"})
            return _response(200, {"id": match[1], "content": base64.b64encode(data).decode(), "sha256": hashlib.sha256(data).hexdigest()})
        if match and method == "DELETE":
            _client("s3").delete_object(Bucket=os.environ["UPLOADS_BUCKET_NAME"], Key=f"objects/{match[1]}")
            return _response(204)

        if method == "POST" and path == "/jobs":
            request = _body(event)
            payload = request.get("payload")
            fault = request.get("test_fault")
            if not isinstance(payload, dict) or fault not in (None, "after_claim_once", "after_commit_once"):
                return _response(400, {"error": "payload or test_fault is invalid"})
            job_id = _key_id(_header(event, "Idempotency-Key"))
            envelope = {"payload": payload, "test_fault": fault}
            encoded = _canonical(envelope)
            digest = hashlib.sha256(encoded.encode()).hexdigest()
            message = _canonical({"job_id": job_id, "request_sha256": digest, **envelope})
            if len(message.encode("utf-8")) > _MAX_SQS_MESSAGE_BYTES:
                return _response(413, {"error": "job message is too large"})
            queued = store.enqueue_job(job_id, digest, encoded)
            if queued is None:
                return _response(409, {"error": "idempotency key was already used with different job data"})
            status, result = queued
            if status == "complete":
                return _response(200, {"id": job_id, "status": status, "result": result})
            _client("sqs").send_message(
                QueueUrl=os.environ["QUEUE_URL"], MessageBody=message,
            )
            return _response(202, {"id": job_id, "status": "queued"})

        if method == "POST" and path == "/coach":
            return _coach(_body(event))

        match = re.fullmatch(r"/jobs/([a-f0-9]{64})", path)
        if match and method == "GET":
            job = store.get_job(match[1])
            if job is None:
                return _response(404, {"error": "job not found"})
            status, attempts, result = job
            return _response(200, {"id": match[1], "status": status, "attempts": attempts, "result": result})
        return _response(404, {"error": "route not found"})
    except _IdempotencyConflict:
        return _response(409, {"error": "idempotency key was already used with different object data"})
    except (ValueError, json.JSONDecodeError):
        return _response(400, {"error": "request is invalid"})
    except Exception:
        return _response(503, {"error": "workload dependency is unavailable"})


def _process_job(message: dict[str, Any]) -> None:
    store = _store()
    job_id = message.get("job_id")
    digest = message.get("request_sha256")
    envelope = {"payload": message.get("payload"), "test_fault": message.get("test_fault")}
    if not isinstance(job_id, str) or not _ID_PATTERN.fullmatch(job_id) or not isinstance(digest, str):
        raise ValueError("queued job envelope is invalid")
    encoded = _canonical(envelope)
    if hashlib.sha256(encoded.encode()).hexdigest() != digest:
        raise ValueError("queued job digest does not match its payload")
    attempts = store.claim_job(job_id, digest, encoded)
    if attempts is None:
        current = store.claim_state(job_id)
        if current is None:
            raise RuntimeError("job claim was not recorded")
        status, current_digest, lease_active = current
        if current_digest != digest:
            raise ValueError("job id was reused with different data")
        if status == "complete":
            return
        if lease_active:
            raise RuntimeError("job is leased by another worker")
        raise RuntimeError("job lease could not be claimed")
    if envelope["test_fault"] == "after_claim_once" and attempts == 1:
        raise RuntimeError("requested one-time failure after durable claim")
    result = {"job_id": job_id, "processed": True, "payload": envelope["payload"]}
    encoded_result = _canonical(result)
    store.complete_job(job_id, encoded_result)
    if envelope["test_fault"] == "after_commit_once" and attempts == 1:
        raise RuntimeError("requested one-time failure after durable commit")


def handler(event: dict[str, Any], context: Any) -> Any:
    """Handle API Gateway v2 HTTP requests and one-message SQS batches."""
    records = event.get("Records") if isinstance(event, dict) else None
    if isinstance(records, list):
        for record in records:
            body = json.loads(record.get("body") or "{}")
            if not isinstance(body, dict):
                raise ValueError("SQS message body must be a JSON object")
            _process_job(body)
        return {"batchItemFailures": []}
    if not isinstance(event, dict):
        return _response(400, {"error": "event is invalid"})
    return _http(event)
