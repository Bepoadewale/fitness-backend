"""Cognito access-token verification for the container API."""

from datetime import datetime, timedelta, timezone

import jwt
from cryptography.hazmat.primitives.asymmetric import rsa

from services import cognito_auth


class FakeJwkClient:
    def __init__(self, key):
        self.key = key

    def get_signing_key_from_jwt(self, _token):
        return self


def _signed_token(private_key, **claims):
    now = datetime.now(timezone.utc)
    return jwt.encode({
        "iss": "https://cognito-idp.eu-west-1.amazonaws.com/eu-west-1_pool",
        "sub": "user-1", "token_use": "access", "client_id": "app-client",
        "iat": now, "exp": now + timedelta(minutes=5), **claims,
    }, private_key, algorithm="RS256", headers={"kid": "test-key"})


def test_cognito_access_tokens_must_match_the_configured_pool_and_client(monkeypatch):
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    monkeypatch.setenv("COGNITO_USER_POOL_ID", "eu-west-1_pool")
    monkeypatch.setenv("COGNITO_CLIENT_ID", "app-client")
    monkeypatch.setenv("COGNITO_REGION", "eu-west-1")
    monkeypatch.setattr(cognito_auth, "_jwks", lambda _issuer: FakeJwkClient(private_key.public_key()))

    assert cognito_auth.authenticated_subject(_signed_token(private_key)) == "user-1"
    assert cognito_auth.authenticated_subject(_signed_token(private_key, client_id="other-client")) is None
    assert cognito_auth.authenticated_subject(_signed_token(private_key, token_use="id")) is None
