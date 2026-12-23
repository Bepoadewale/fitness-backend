"""Small Lambda adapter for the DavDeploy Nova serverless workload profile."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
from typing import Any

_CLIENTS: dict[str, Any] = {}
_SCHEMA_READY = False
_MAX_BODY_BYTES = 256 * 1024
_MAX_SQS_MESSAGE_BYTES = 240 * 1024
_ID_PATTERN = re.compile(r"^[a-f0-9]{64}$")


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


def _http(event: dict[str, Any]) -> dict[str, Any]:
    context = event.get("requestContext") or {}
    http = context.get("http") or {}
    method = str(http.get("method") or "GET").upper()
    path = str(event.get("rawPath") or "/")
    try:
        if method == "GET" and path == "/health":
            _ensure_schema()
            _execute("SELECT 1")
            return _response(200, {"status": "ok"})

        if method == "POST" and path == "/records":
            _ensure_schema()
            payload = _body(event)
            key = _key_id(_header(event, "Idempotency-Key"))
            encoded = _canonical(payload)
            digest = hashlib.sha256(encoded.encode()).hexdigest()
            rows = _execute(
                "INSERT INTO nova_records (id,payload,payload_sha256) VALUES (:id,CAST(:payload AS jsonb),:digest) "
                "ON CONFLICT (id) DO UPDATE SET updated_at=now() WHERE nova_records.payload_sha256=EXCLUDED.payload_sha256 "
                "RETURNING id,payload::text",
                {"id": key, "payload": encoded, "digest": digest},
            ).get("records", [])
            if not rows:
                return _response(409, {"error": "idempotency key was already used with different record data"})
            return _response(201, {"id": key, "record": _json_cell(_row(rows[0])[1])})

        match = re.fullmatch(r"/records/([a-f0-9]{64})", path)
        if match and method == "GET":
            _ensure_schema()
            rows = _execute("SELECT payload::text FROM nova_records WHERE id=:id", {"id": match[1]}).get("records", [])
            return _response(200, {"id": match[1], "record": _json_cell(_row(rows[0])[0])}) if rows else _response(404, {"error": "record not found"})
        if match and method == "DELETE":
            _ensure_schema()
            _execute("DELETE FROM nova_records WHERE id=:id", {"id": match[1]})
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
            _ensure_schema()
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
            rows = _execute(
                "INSERT INTO nova_jobs (job_id,request_sha256,payload,status) VALUES (:id,:digest,CAST(:payload AS jsonb),'queued') "
                "ON CONFLICT (job_id) DO UPDATE SET updated_at=now() WHERE nova_jobs.request_sha256=EXCLUDED.request_sha256 "
                "RETURNING status,result::text",
                {"id": job_id, "digest": digest, "payload": encoded},
            ).get("records", [])
            if not rows:
                return _response(409, {"error": "idempotency key was already used with different job data"})
            status, result = _row(rows[0])
            if status == "complete":
                return _response(200, {"id": job_id, "status": status, "result": _json_cell(result)})
            _client("sqs").send_message(
                QueueUrl=os.environ["QUEUE_URL"], MessageBody=message,
            )
            return _response(202, {"id": job_id, "status": "queued"})

        match = re.fullmatch(r"/jobs/([a-f0-9]{64})", path)
        if match and method == "GET":
            _ensure_schema()
            rows = _execute("SELECT status,attempts,result::text FROM nova_jobs WHERE job_id=:id", {"id": match[1]}).get("records", [])
            if not rows:
                return _response(404, {"error": "job not found"})
            status, attempts, result = _row(rows[0])
            return _response(200, {"id": match[1], "status": status, "attempts": attempts, "result": _json_cell(result)})
        return _response(404, {"error": "route not found"})
    except _IdempotencyConflict:
        return _response(409, {"error": "idempotency key was already used with different object data"})
    except (ValueError, json.JSONDecodeError):
        return _response(400, {"error": "request is invalid"})
    except Exception:
        return _response(503, {"error": "workload dependency is unavailable"})


def _process_job(message: dict[str, Any]) -> None:
    _ensure_schema()
    job_id = message.get("job_id")
    digest = message.get("request_sha256")
    envelope = {"payload": message.get("payload"), "test_fault": message.get("test_fault")}
    if not isinstance(job_id, str) or not _ID_PATTERN.fullmatch(job_id) or not isinstance(digest, str):
        raise ValueError("queued job envelope is invalid")
    encoded = _canonical(envelope)
    if hashlib.sha256(encoded.encode()).hexdigest() != digest:
        raise ValueError("queued job digest does not match its payload")
    rows = _execute(
        "INSERT INTO nova_jobs (job_id,request_sha256,payload,status,attempts,lease_until) "
        "VALUES (:id,:digest,CAST(:payload AS jsonb),'processing',1,now()+interval '120 seconds') "
        "ON CONFLICT (job_id) DO UPDATE SET status='processing',attempts=nova_jobs.attempts+1, "
        "lease_until=now()+interval '120 seconds',updated_at=now() WHERE nova_jobs.request_sha256=EXCLUDED.request_sha256 "
        "AND nova_jobs.status<>'complete' AND (nova_jobs.status<>'processing' OR nova_jobs.lease_until<=now()) "
        "RETURNING attempts",
        {"id": job_id, "digest": digest, "payload": encoded},
    ).get("records", [])
    if not rows:
        current = _execute("SELECT status,request_sha256,(lease_until>now()) FROM nova_jobs WHERE job_id=:id", {"id": job_id}).get("records", [])
        if not current:
            raise RuntimeError("job claim was not recorded")
        status, current_digest, lease_active = _row(current[0])
        if current_digest != digest:
            raise ValueError("job id was reused with different data")
        if status == "complete":
            return
        if lease_active:
            raise RuntimeError("job is leased by another worker")
        raise RuntimeError("job lease could not be claimed")
    attempts = _row(rows[0])[0]
    if envelope["test_fault"] == "after_claim_once" and attempts == 1:
        raise RuntimeError("requested one-time failure after durable claim")
    result = {"job_id": job_id, "processed": True, "payload": envelope["payload"]}
    encoded_result = _canonical(result)
    _execute(
        "WITH effect AS (INSERT INTO nova_job_effects (job_id,result) VALUES (:id,CAST(:result AS jsonb)) "
        "ON CONFLICT (job_id) DO UPDATE SET result=EXCLUDED.result RETURNING job_id) "
        "UPDATE nova_jobs SET status='complete',result=CAST(:result AS jsonb),lease_until=NULL,updated_at=now() "
        "WHERE job_id=:id AND status='processing' RETURNING job_id",
        {"id": job_id, "result": encoded_result},
    )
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
