"""Durable, user-scoped storage for the hosted container workload."""

from __future__ import annotations

import hashlib
import json
import os
import uuid
from typing import Any


class IdempotencyConflict(ValueError):
    """An idempotency key was reused for a different request body."""


class WorkloadStoreUnavailable(RuntimeError):
    """Required database or object-store configuration is unavailable."""


_SCHEMA_READY = False
_LEASE_SECONDS = 45


def _database_settings() -> dict[str, Any]:
    raw_secret = os.environ.get("DATABASE_SECRET")
    if not raw_secret and os.environ.get("DATABASE_SECRET_ARN"):
        import boto3

        try:
            region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
            client = boto3.client("secretsmanager", region_name=region) if region else boto3.client("secretsmanager")
            raw_secret = client.get_secret_value(SecretId=os.environ["DATABASE_SECRET_ARN"]).get("SecretString")
        except Exception:
            raise WorkloadStoreUnavailable("database configuration is unavailable") from None
    try:
        secret = json.loads(raw_secret or "")
    except (json.JSONDecodeError, TypeError):
        raise WorkloadStoreUnavailable("database configuration is unavailable") from None
    if not isinstance(secret, dict) or not secret.get("password"):
        raise WorkloadStoreUnavailable("database configuration is unavailable")
    host = os.environ.get("DATABASE_HOST") or secret.get("host")
    if not host:
        raise WorkloadStoreUnavailable("database configuration is unavailable")
    return {
        "host": host,
        "port": int(os.environ.get("DATABASE_PORT") or secret.get("port") or 5432),
        "dbname": os.environ.get("DATABASE_NAME") or secret.get("dbname") or "application",
        "user": secret.get("username") or os.environ.get("DATABASE_USER"),
        "password": secret["password"],
        "sslmode": "require",
        "connect_timeout": 5,
    }


def _connect() -> Any:
    import psycopg

    return psycopg.connect(**_database_settings(), autocommit=True)


def _ensure_schema(connection: Any) -> None:
    global _SCHEMA_READY
    if _SCHEMA_READY:
        return
    connection.execute(
        "CREATE TABLE IF NOT EXISTS fitness_uploads ("
        "upload_id text PRIMARY KEY, owner_digest text NOT NULL, idempotency_digest text NOT NULL, "
        "object_key text NOT NULL UNIQUE, payload_sha256 text NOT NULL, content_type text NOT NULL, "
        "status text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), "
        "UNIQUE (owner_digest, idempotency_digest))"
    )
    connection.execute(
        "CREATE TABLE IF NOT EXISTS fitness_jobs ("
        "job_id text PRIMARY KEY, owner_digest text NOT NULL, idempotency_digest text NOT NULL, "
        "request_sha256 text NOT NULL, payload jsonb NOT NULL, status text NOT NULL, "
        "attempts integer NOT NULL DEFAULT 0, lease_until timestamptz, lease_token text, "
        "result jsonb, fail_once boolean NOT NULL DEFAULT false, updated_at timestamptz NOT NULL DEFAULT now(), "
        "UNIQUE (owner_digest, idempotency_digest))"
    )
    _SCHEMA_READY = True


def _digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def owner_digest(subject: str) -> str:
    return _digest(subject)


def _bucket_name() -> str:
    bucket = os.environ.get("UPLOADS_BUCKET_NAME", "").strip()
    if not bucket:
        raise WorkloadStoreUnavailable("private uploads are not configured")
    return bucket


def _s3() -> Any:
    import boto3

    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    return boto3.client("s3", region_name=region) if region else boto3.client("s3")


def put_upload(subject: str, key: str, body: bytes, content_type: str) -> tuple[str, bool]:
    """Write one private object, returning its user-scoped id and whether it was new."""
    bucket = _bucket_name()
    user = owner_digest(subject)
    idempotency = _digest(key)
    payload_digest = hashlib.sha256(body).hexdigest()
    with _connect() as connection:
        _ensure_schema(connection)
        row = connection.execute(
            "SELECT upload_id, object_key, payload_sha256, content_type, status FROM fitness_uploads "
            "WHERE owner_digest=%s AND idempotency_digest=%s",
            (user, idempotency),
        ).fetchone()
        created = False
        if row is None:
            upload_id = str(uuid.uuid4())
            object_key = f"users/{user}/uploads/{upload_id}"
            row = connection.execute(
                "INSERT INTO fitness_uploads (upload_id,owner_digest,idempotency_digest,object_key,"
                "payload_sha256,content_type,status) VALUES (%s,%s,%s,%s,%s,%s,'pending') "
                "ON CONFLICT (owner_digest,idempotency_digest) DO NOTHING "
                "RETURNING upload_id,object_key,payload_sha256,content_type,status",
                (upload_id, user, idempotency, object_key, payload_digest, content_type),
            ).fetchone()
            created = row is not None
            if row is None:
                row = connection.execute(
                    "SELECT upload_id,object_key,payload_sha256,content_type,status FROM fitness_uploads "
                    "WHERE owner_digest=%s AND idempotency_digest=%s",
                    (user, idempotency),
                ).fetchone()
        if row is None:
            raise RuntimeError("upload idempotency record could not be read")
        upload_id, object_key, stored_digest, stored_type, status = row
        if stored_digest != payload_digest or stored_type != content_type:
            raise IdempotencyConflict("Idempotency-Key was already used for a different upload.")
        if status == "complete":
            return upload_id, False
        _s3().put_object(Bucket=bucket, Key=object_key, Body=body, ContentType=content_type,
                         Metadata={"sha256": payload_digest})
        connection.execute(
            "UPDATE fitness_uploads SET status='complete' WHERE upload_id=%s AND owner_digest=%s",
            (upload_id, user),
        )
        return upload_id, created


def get_upload(subject: str, upload_id: str) -> tuple[bytes, str] | None:
    user = owner_digest(subject)
    with _connect() as connection:
        _ensure_schema(connection)
        row = connection.execute(
            "SELECT object_key,content_type FROM fitness_uploads "
            "WHERE upload_id=%s AND owner_digest=%s AND status='complete'",
            (upload_id, user),
        ).fetchone()
    if row is None:
        return None
    result = _s3().get_object(Bucket=_bucket_name(), Key=row[0])
    return result["Body"].read(), row[1]


def delete_upload(subject: str, upload_id: str) -> bool:
    user = owner_digest(subject)
    with _connect() as connection:
        _ensure_schema(connection)
        row = connection.execute(
            "SELECT object_key FROM fitness_uploads WHERE upload_id=%s AND owner_digest=%s",
            (upload_id, user),
        ).fetchone()
        if row is None:
            return False
        _s3().delete_object(Bucket=_bucket_name(), Key=row[0])
        connection.execute(
            "DELETE FROM fitness_uploads WHERE upload_id=%s AND owner_digest=%s", (upload_id, user)
        )
    return True


def enqueue_job(subject: str, key: str, message: str, *, fail_once: bool = False) -> tuple[str, str, bool]:
    """Persist a job before SQS delivery; duplicate deliveries are safe to repeat."""
    user = owner_digest(subject)
    idempotency = _digest(key)
    payload = {"message": message}
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    request_digest = _digest(encoded)
    with _connect() as connection:
        _ensure_schema(connection)
        row = connection.execute(
            "SELECT job_id,request_sha256,status FROM fitness_jobs "
            "WHERE owner_digest=%s AND idempotency_digest=%s",
            (user, idempotency),
        ).fetchone()
        created = False
        if row is None:
            job_id = str(uuid.uuid4())
            row = connection.execute(
                "INSERT INTO fitness_jobs (job_id,owner_digest,idempotency_digest,request_sha256,payload,status,fail_once) "
                "VALUES (%s,%s,%s,%s,%s::jsonb,'queued',%s) "
                "ON CONFLICT (owner_digest,idempotency_digest) DO NOTHING "
                "RETURNING job_id,request_sha256,status",
                (job_id, user, idempotency, request_digest, encoded, fail_once),
            ).fetchone()
            created = row is not None
            if row is None:
                row = connection.execute(
                    "SELECT job_id,request_sha256,status FROM fitness_jobs "
                    "WHERE owner_digest=%s AND idempotency_digest=%s",
                    (user, idempotency),
                ).fetchone()
        if row is None:
            raise RuntimeError("job idempotency record could not be read")
        job_id, stored_digest, status = row
        if stored_digest != request_digest:
            raise IdempotencyConflict("Idempotency-Key was already used for a different job.")
    if status != "complete":
        import boto3

        region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
        client = boto3.client("sqs", region_name=region) if region else boto3.client("sqs")
        client.send_message(QueueUrl=os.environ["QUEUE_URL"], MessageBody=json.dumps({"job_id": job_id}))
    return job_id, status, created


def get_job(subject: str, job_id: str) -> dict[str, Any] | None:
    user = owner_digest(subject)
    with _connect() as connection:
        _ensure_schema(connection)
        row = connection.execute(
            "SELECT status,attempts,result FROM fitness_jobs WHERE job_id=%s AND owner_digest=%s",
            (job_id, user),
        ).fetchone()
    if row is None:
        return None
    status, attempts, result = row
    return {"job_id": job_id, "status": status, "attempts": attempts, "result": result}


def job_status(job_id: str) -> str | None:
    """Worker-only state lookup used to acknowledge already completed duplicates."""
    with _connect() as connection:
        _ensure_schema(connection)
        row = connection.execute("SELECT status FROM fitness_jobs WHERE job_id=%s", (job_id,)).fetchone()
    return row[0] if row else None


def claim_job(job_id: str) -> dict[str, Any] | None:
    token = str(uuid.uuid4())
    with _connect() as connection:
        _ensure_schema(connection)
        row = connection.execute(
            "UPDATE fitness_jobs SET status='processing',attempts=attempts+1,"
            "lease_until=now()+(%s * interval '1 second'),lease_token=%s,updated_at=now() "
            "WHERE job_id=%s AND status<>'complete' "
            "AND (status<>'processing' OR lease_until<=now()) "
            "RETURNING attempts,payload,fail_once",
            (_LEASE_SECONDS, token, job_id),
        ).fetchone()
    if row is None:
        return None
    attempts, payload, fail_once = row
    return {"job_id": job_id, "lease_token": token, "attempts": attempts,
            "payload": payload, "fail_once": fail_once}


def abandon_first_attempt(job_id: str, lease_token: str) -> None:
    """Consume a single test fault; leave the lease for redelivery to reclaim."""
    with _connect() as connection:
        _ensure_schema(connection)
        connection.execute(
            "UPDATE fitness_jobs SET fail_once=false,updated_at=now() "
            "WHERE job_id=%s AND status='processing' AND lease_token=%s",
            (job_id, lease_token),
        )


def complete_job(job_id: str, lease_token: str, result: dict[str, Any]) -> bool:
    with _connect() as connection:
        _ensure_schema(connection)
        row = connection.execute(
            "UPDATE fitness_jobs SET status='complete',result=%s::jsonb,lease_until=NULL,lease_token=NULL,"
            "updated_at=now() WHERE job_id=%s AND status='processing' AND lease_token=%s RETURNING job_id",
            (json.dumps(result, sort_keys=True, separators=(",", ":")), job_id, lease_token),
        ).fetchone()
    return row is not None

