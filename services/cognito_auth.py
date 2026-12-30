"""Verify access tokens issued by the container blueprint's Cognito user pool."""

from __future__ import annotations

import os
from functools import lru_cache

import jwt
from jwt import PyJWKClient


def settings() -> tuple[str, str] | None:
    pool_id = os.environ.get("COGNITO_USER_POOL_ID")
    client_id = os.environ.get("COGNITO_CLIENT_ID")
    region = os.environ.get("COGNITO_REGION")
    if not pool_id or not client_id or not region:
        return None
    return f"https://cognito-idp.{region}.amazonaws.com/{pool_id}", client_id


@lru_cache(maxsize=8)
def _jwks(issuer: str) -> PyJWKClient:
    return PyJWKClient(f"{issuer}/.well-known/jwks.json", cache_keys=True, timeout=3)


def authenticated_subject(token: str | None) -> str | None:
    """Return the Cognito subject only for a valid access token for this app client."""
    configuration = settings()
    if configuration is None or not isinstance(token, str) or not token:
        return None
    issuer, client_id = configuration
    try:
        signing_key = _jwks(issuer).get_signing_key_from_jwt(token)
        claims = jwt.decode(token, signing_key.key, algorithms=["RS256"], issuer=issuer,
                            options={"verify_aud": False})
    except (jwt.InvalidTokenError, jwt.PyJWKClientError, ValueError):
        return None
    subject = claims.get("sub")
    if claims.get("token_use") != "access" or claims.get("client_id") != client_id:
        return None
    return subject if isinstance(subject, str) and subject else None
