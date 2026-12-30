"""The container app: in memory without a database, PostgreSQL when DavDeploy injects one."""
import json
import sys
import types

import pytest

sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
import container_app  # noqa: E402


class FakeConnection:
    def __init__(self, store, fail=False):
        self.store, self.fail, self.result = store, fail, None

    def __enter__(self):
        if self.fail:
            raise OSError("unreachable")
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=()):
        if sql.startswith("INSERT"):
            name, digest = params
            self.result = None if name in self.store else (name,)
            self.store.setdefault(name, digest)
        elif sql.startswith("SELECT password_hash"):
            self.result = (self.store[params[0]],) if params[0] in self.store else None
        else:
            self.result = (1,)
        return self

    def fetchone(self):
        return self.result


@pytest.fixture
def client(monkeypatch):
    container_app.users.clear()
    monkeypatch.setenv("FITNESS_ALLOW_LOCAL_AUTH", "true")
    return container_app.app.test_client()


def test_without_a_database_users_live_in_memory(client, monkeypatch):
    monkeypatch.delenv("DATABASE_HOST", raising=False)
    assert client.get("/healthz").json == {"status": "ok", "version": "2"}
    assert client.post("/signup", json={"username": "a", "password": "p"}).status_code == 201
    assert client.post("/login", json={"username": "a", "password": "p"}).status_code == 200


def _database(monkeypatch, store, fail=False):
    monkeypatch.setenv("DATABASE_HOST", "db.internal")
    monkeypatch.setenv("DATABASE_SECRET", json.dumps({"username": "davdeploy", "password": "x"}))
    monkeypatch.setattr(container_app, "connect", lambda: FakeConnection(store, fail))


def test_with_a_database_users_are_stored_in_postgres(client, monkeypatch):
    store = {}
    _database(monkeypatch, store)
    assert client.get("/healthz").json == {"status": "ok", "version": "2"}
    assert client.get("/readyz").json == {"status": "ok", "version": "2", "database": "ok"}
    assert client.post("/signup", json={"username": "a", "password": "p"}).status_code == 201
    assert client.post("/signup", json={"username": "a", "password": "p"}).status_code == 400
    assert client.post("/login", json={"username": "a", "password": "p"}).status_code == 200
    assert "a" in store and not container_app.users


def test_health_fails_when_the_database_is_unreachable(client, monkeypatch):
    _database(monkeypatch, {}, fail=True)
    assert client.get("/readyz").status_code == 503


def test_liveness_does_not_open_a_database_connection(client, monkeypatch):
    def fail_if_called():
        raise AssertionError("liveness must not wake the database")

    monkeypatch.setenv("DATABASE_HOST", "db.internal")
    monkeypatch.setattr(container_app, "connect", fail_if_called)
    assert client.get("/healthz").status_code == 200


def test_encouragement_returns_audio_without_writing_to_the_container(monkeypatch):
    monkeypatch.setattr(container_app, "cognito_settings", lambda: ("issuer", "client"))
    monkeypatch.setattr(container_app, "authenticated_subject", lambda _token: "user-1")
    monkeypatch.setattr(container_app, "_polly_budget", lambda _user: 1)
    monkeypatch.setattr(container_app, "synthesize_speech", lambda _text: b"mp3-bytes")
    response = container_app.app.test_client().post(
        "/encourage", json={"message": "Keep going!"}, headers={"Authorization": "Bearer test-token"}
    )
    assert response.status_code == 200
    assert response.mimetype == "audio/mpeg"
    assert response.data == b"mp3-bytes"
    assert "filename=\"encouragement.mp3\"" in response.headers["Content-Disposition"]


def test_encouragement_rejects_bad_requests_without_calling_polly(client, monkeypatch):
    monkeypatch.setattr(container_app, "cognito_settings", lambda: ("issuer", "client"))
    monkeypatch.setattr(container_app, "authenticated_subject", lambda _token: "user-1")
    called = False

    def unexpected(_text):
        nonlocal called
        called = True
        return b""

    monkeypatch.setattr(container_app, "synthesize_speech", unexpected)
    assert client.get("/encourage").status_code == 405
    assert client.post("/encourage", json={"message": " "}).status_code == 400
    assert client.post("/encourage", json={"message": "x" * 201}).status_code == 400
    assert not called


def test_billable_routes_fail_closed_without_sign_in(monkeypatch):
    monkeypatch.setattr(container_app, "cognito_settings", lambda: None)
    called = False

    def unexpected(_text):
        nonlocal called
        called = True
        return b""

    monkeypatch.setattr(container_app, "synthesize_speech", unexpected)
    response = container_app.app.test_client().post("/encourage", json={"message": "Hello"})
    assert response.status_code == 503
    assert not called


def test_speech_usage_limits_fail_closed_without_cache_and_return_limit_status(monkeypatch):
    monkeypatch.setattr(container_app, "cognito_settings", lambda: ("issuer", "client"))
    monkeypatch.setattr(container_app, "authenticated_subject", lambda _token: "user-1")
    monkeypatch.setattr(container_app, "_polly_budget", lambda _user: None)
    response = container_app.app.test_client().post("/encourage", json={}, headers={"Authorization": "Bearer token"})
    assert response.status_code == 503

    monkeypatch.setattr(container_app, "_polly_budget", lambda _user: -1)
    response = container_app.app.test_client().post("/encourage", json={}, headers={"Authorization": "Bearer token"})
    assert response.status_code == 429


def test_settings_read_the_password_from_the_injected_secret(monkeypatch):
    _database(monkeypatch, {})
    monkeypatch.setenv("DATABASE_PORT", "5432")
    settings = container_app.database_settings()
    assert settings["user"] == "davdeploy" and settings["password"] == "x" and settings["sslmode"] == "require"


def test_container_signin_uses_the_injected_cognito_pool(client, monkeypatch):
    calls = []

    class FakeCognito:
        def sign_up(self, **kwargs):
            calls.append(("sign_up", kwargs))

        def confirm_sign_up(self, **kwargs):
            calls.append(("confirm_sign_up", kwargs))

        def initiate_auth(self, **kwargs):
            calls.append(("initiate_auth", kwargs))
            return {"AuthenticationResult": {"AccessToken": "access-token", "ExpiresIn": 3600}}

    monkeypatch.setattr(container_app, "cognito_settings", lambda: ("issuer", "app-client"))
    monkeypatch.setattr(container_app, "_auth_budget_response", lambda *_args: None)
    monkeypatch.setattr(container_app, "aws_client", lambda service: FakeCognito() if service == "cognito-idp" else None)

    signed_up = client.post("/signup", json={"username": "user@example.com", "password": "StrongPass1"})
    confirmed = client.post("/confirm-signup", json={"username": "user@example.com", "code": "123456"})
    signed_in = client.post("/login", json={"username": "user@example.com", "password": "StrongPass1"})

    assert signed_up.status_code == 202 and confirmed.status_code == 200
    assert signed_in.status_code == 200 and signed_in.get_json()["access_token"] == "access-token"
    assert [operation for operation, _kwargs in calls] == ["sign_up", "confirm_sign_up", "initiate_auth"]
