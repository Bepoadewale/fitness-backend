"""Authenticated container storage and durable job API contracts."""

import json
import sys
import types
import uuid

import pytest

sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
import container_app  # noqa: E402
from services import container_workload_store


def _auth(monkeypatch):
    monkeypatch.setattr(container_app, "cognito_settings", lambda: ("issuer", "client"))
    monkeypatch.setattr(container_app, "authenticated_subject", lambda _token: "subject-1")
    monkeypatch.setattr(container_app, "_auth_budget_response", lambda *_args: None)


def _database(monkeypatch):
    monkeypatch.setenv("DATABASE_HOST", "db.internal")
    monkeypatch.setenv("DATABASE_SECRET", json.dumps({"username": "app", "password": "test"}))


def test_worker_database_settings_can_resolve_the_secret_arn_from_secrets_manager(monkeypatch):
    requests = []

    class SecretsManager:
        def get_secret_value(self, **kwargs):
            requests.append(kwargs)
            return {"SecretString": json.dumps({"username": "app", "password": "test"})}

    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(
        client=lambda service, **kwargs: SecretsManager() if service == "secretsmanager" else None
    ))
    monkeypatch.delenv("DATABASE_SECRET", raising=False)
    monkeypatch.setenv("DATABASE_SECRET_ARN", "arn:aws:secretsmanager:us-east-1:123456789012:secret:rds")
    monkeypatch.setenv("DATABASE_HOST", "db.internal")
    monkeypatch.setenv("AWS_REGION", "us-east-1")

    settings = container_workload_store._database_settings()

    assert settings["host"] == "db.internal" and settings["password"] == "test"
    assert requests == [{"SecretId": "arn:aws:secretsmanager:us-east-1:123456789012:secret:rds"}]


def test_worker_database_settings_fail_closed_when_secret_arn_lookup_fails(monkeypatch):
    class SecretsManager:
        def get_secret_value(self, **_kwargs):
            raise RuntimeError("AccessDenied")

    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(
        client=lambda *_args, **_kwargs: SecretsManager()
    ))
    monkeypatch.delenv("DATABASE_SECRET", raising=False)
    monkeypatch.setenv("DATABASE_SECRET_ARN", "arn:aws:secretsmanager:us-east-1:123456789012:secret:rds")
    monkeypatch.setenv("DATABASE_HOST", "db.internal")

    with pytest.raises(container_workload_store.WorkloadStoreUnavailable):
        container_workload_store._database_settings()


def test_private_upload_routes_are_authenticated_idempotent_and_user_scoped(monkeypatch):
    _auth(monkeypatch)
    _database(monkeypatch)
    monkeypatch.setenv("UPLOADS_BUCKET_NAME", "davdeploy-test-uploads")
    upload_id = str(uuid.uuid4())
    calls = []

    def put(subject, key, payload, content_type):
        calls.append((subject, key, payload, content_type))
        return upload_id, len(calls) == 1

    monkeypatch.setattr(container_app.container_workload_store, "put_upload", put)
    monkeypatch.setattr(container_app.container_workload_store, "get_upload",
                        lambda subject, item: (b"private bytes", "text/plain")
                        if subject == "subject-1" and item == upload_id else None)
    monkeypatch.setattr(container_app.container_workload_store, "delete_upload",
                        lambda subject, item: subject == "subject-1" and item == upload_id)
    client = container_app.app.test_client()
    headers = {"Idempotency-Key": "upload-1", "Content-Type": "text/plain"}
    created = client.post("/uploads", data=b"private bytes", headers=headers)
    assert created.status_code == 201 and created.get_json() == {"upload_id": upload_id}
    assert calls == [("subject-1", "upload-1", b"private bytes", "text/plain")]
    read = client.get(f"/uploads/{upload_id}")
    assert read.status_code == 200 and read.data == b"private bytes"
    assert read.headers["Cache-Control"] == "private, no-store"
    assert client.delete(f"/uploads/{upload_id}").get_json() == {"deleted": True}
    assert client.post("/uploads", data=b"missing key").status_code == 400


def test_job_api_requires_idempotency_and_keeps_failure_hook_off_by_default(monkeypatch):
    _auth(monkeypatch)
    _database(monkeypatch)
    monkeypatch.setenv("QUEUE_URL", "https://sqs.us-east-1.amazonaws.com/1/jobs")
    client = container_app.app.test_client()
    payload = {"message": "deliver once", "simulate_worker_exit_once": True}
    assert client.post("/jobs", json=payload).status_code == 400
    response = client.post("/jobs", json=payload, headers={"Idempotency-Key": "job-1"})
    assert response.status_code == 400


def test_job_status_is_scoped_to_the_signed_in_user(monkeypatch):
    _auth(monkeypatch)
    job_id = str(uuid.uuid4())
    monkeypatch.setattr(container_app.container_workload_store, "get_job",
                        lambda subject, item: {"job_id": item, "status": "complete", "attempts": 2,
                                              "result": {"processed": True}}
                        if subject == "subject-1" and item == job_id else None)
    client = container_app.app.test_client()
    assert client.get(f"/jobs/{job_id}").get_json()["attempts"] == 2
    assert client.get("/jobs/not-a-uuid").status_code == 404
