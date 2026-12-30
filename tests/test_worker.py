"""Background jobs: the app enqueues to QUEUE_URL and the worker drains it."""
import json
import sys
import types

sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
import container_app  # noqa: E402
import worker  # noqa: E402


def _authenticated(monkeypatch):
    monkeypatch.setattr(container_app, "cognito_settings", lambda: ("issuer", "client"))
    monkeypatch.setattr(container_app, "authenticated_subject", lambda _token: "user-1")
    monkeypatch.setattr(container_app, "_auth_budget_response", lambda *_args: None)


class FakeSqs:
    def __init__(self, messages=()):
        self.sent, self.deleted, self.messages = [], [], list(messages)

    def send_message(self, QueueUrl, MessageBody):
        self.sent.append((QueueUrl, json.loads(MessageBody)))
        return {"MessageId": "job-1"}

    def receive_message(self, **kwargs):
        messages, self.messages = self.messages, []
        return {"Messages": messages}

    def delete_message(self, QueueUrl, ReceiptHandle):
        self.deleted.append(ReceiptHandle)


def test_jobs_need_a_queue(monkeypatch):
    _authenticated(monkeypatch)
    monkeypatch.delenv("QUEUE_URL", raising=False)
    response = container_app.app.test_client().post("/jobs", json={"message": "hi"})
    assert response.status_code == 503


def test_a_job_is_queued(monkeypatch):
    _authenticated(monkeypatch)
    sqs = FakeSqs()
    monkeypatch.setenv("QUEUE_URL", "https://sqs.us-east-1.amazonaws.com/1/jobs")
    monkeypatch.setitem(sys.modules, "boto3", types.SimpleNamespace(client=lambda name: sqs))
    client = container_app.app.test_client()
    assert client.post("/jobs", json={"message": "hi"}).get_json() == {"job_id": "job-1"}
    assert sqs.sent == [("https://sqs.us-east-1.amazonaws.com/1/jobs", {"message": "hi"})]
    assert client.post("/jobs", json={"message": ""}).status_code == 400


def test_the_worker_deletes_handled_jobs_and_keeps_failed_ones():
    sqs = FakeSqs([
        {"Body": json.dumps({"message": "ok"}), "ReceiptHandle": "a"},
        {"Body": "not json", "ReceiptHandle": "b"},
    ])
    assert worker.poll_once(sqs, "queue") == 1
    assert sqs.deleted == ["a"]
