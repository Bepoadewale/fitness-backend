"""The container app: in memory without a database, PostgreSQL when DavDeploy injects one."""
import json
import sys
import types

import pytest

sys.modules.setdefault("boto3", types.SimpleNamespace(client=lambda *a, **k: None))
import app as container_app  # noqa: E402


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
    assert client.get("/healthz").json == {"status": "ok", "version": "2", "database": "ok"}
    assert client.post("/signup", json={"username": "a", "password": "p"}).status_code == 201
    assert client.post("/signup", json={"username": "a", "password": "p"}).status_code == 400
    assert client.post("/login", json={"username": "a", "password": "p"}).status_code == 200
    assert "a" in store and not container_app.users


def test_health_fails_when_the_database_is_unreachable(client, monkeypatch):
    _database(monkeypatch, {}, fail=True)
    assert client.get("/healthz").status_code == 503


def test_settings_read_the_password_from_the_injected_secret(monkeypatch):
    _database(monkeypatch, {})
    monkeypatch.setenv("DATABASE_PORT", "5432")
    settings = container_app.database_settings()
    assert settings["user"] == "davdeploy" and settings["password"] == "x" and settings["sslmode"] == "require"
