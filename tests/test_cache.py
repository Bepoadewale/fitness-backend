"""The Redis-compatible cache DavDeploy's cache add-on injects."""
import sys
import types

sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
import container_app  # noqa: E402
import worker  # noqa: E402


class FakeRedis:
    instances = []

    def __init__(self, **kwargs):
        self.kwargs, self.values, self.healthy = kwargs, {}, True
        FakeRedis.instances.append(self)

    def ping(self):
        if not self.healthy:
            raise ConnectionError("down")
        return True

    def incr(self, key):
        self.values[key] = int(self.values.get(key, 0)) + 1
        return self.values[key]

    def get(self, key):
        return self.values.get(key)


def _with_cache(monkeypatch, store=None):
    shared = store or FakeRedis()
    monkeypatch.setitem(sys.modules, "redis", types.SimpleNamespace(Redis=lambda **kwargs: (
        shared.kwargs.update(kwargs) or shared)))
    monkeypatch.setenv("REDIS_HOST", "davdeploy-x-cache.serverless.use1.cache.amazonaws.com")
    monkeypatch.setenv("REDIS_PORT", "6379")
    monkeypatch.setenv("REDIS_TLS", "true")
    monkeypatch.delenv("DATABASE_HOST", raising=False)
    return shared


def _authenticated(monkeypatch):
    monkeypatch.setattr(container_app, "cognito_settings", lambda: ("issuer", "client"))
    monkeypatch.setattr(container_app, "authenticated_subject", lambda _token: "user-1")
    monkeypatch.setattr(container_app, "_auth_budget_response", lambda *_args: None)


def test_without_a_cache_the_endpoints_say_so(monkeypatch):
    _authenticated(monkeypatch)
    monkeypatch.delenv("REDIS_HOST", raising=False)
    monkeypatch.delenv("DATABASE_HOST", raising=False)
    client = container_app.app.test_client()
    assert client.post("/visits").status_code == 503
    assert client.get("/healthz").get_json() == {"status": "ok", "version": "2"}


def test_visits_are_counted_in_the_cache_over_tls(monkeypatch):
    _authenticated(monkeypatch)
    store = _with_cache(monkeypatch)
    client = container_app.app.test_client()
    assert client.post("/visits").get_json() == {"visits": 1}
    assert client.post("/visits").get_json() == {"visits": 2}
    assert store.kwargs["ssl"] is True and store.kwargs["port"] == 6379
    assert client.get("/readyz").get_json() == {"status": "ok", "version": "2", "cache": "ok"}


def test_health_fails_when_the_cache_is_unreachable(monkeypatch):
    store = _with_cache(monkeypatch)
    store.healthy = False
    response = container_app.app.test_client().get("/readyz")
    assert response.status_code == 503 and response.get_json()["cache"] == "unreachable"


def test_liveness_does_not_ping_the_cache(monkeypatch):
    store = _with_cache(monkeypatch)
    store.healthy = False
    response = container_app.app.test_client().get("/healthz")
    assert response.status_code == 200


def test_the_worker_counts_processed_jobs_in_the_cache(monkeypatch):
    _authenticated(monkeypatch)
    store = _with_cache(monkeypatch)

    class JobStore:
        def claim_job(self, job_id):
            return {"job_id": job_id, "lease_token": "lease", "attempts": 1,
                    "payload": {"message": "hi"}, "fail_once": False}

        def complete_job(self, *_args):
            return True

        def job_status(self, _job_id):
            return None

    monkeypatch.setattr(worker, "container_workload_store", JobStore())

    class Sqs:
        def receive_message(self, **_kwargs):
            return {"Messages": [{"Body": '{"job_id": "job-1"}', "ReceiptHandle": "r1"}]}

        def delete_message(self, **_kwargs):
            pass

    assert worker.poll_once(Sqs(), "https://sqs/jobs", worker.cache()) == 1
    response = container_app.app.test_client().get("/jobs/processed")
    assert response.get_json() == {"processed": 1}
