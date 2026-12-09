"""Cognito access token validation (framework-free).

Checks: RS256 signature against the pool's JWKS (keys cached), iss, exp (with
leeway for clock skew), token_use == "access" and client_id. Cognito access
tokens carry no aud claim, so audience verification is disabled and client_id
is checked instead. ID tokens are rejected: they describe the user, they do not
authorize API calls.
"""

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol

import jwt
from jwt import PyJWK, PyJWKClient
from jwt.exceptions import PyJWKClientConnectionError, PyJWKClientError, PyJWTError

ALGORITHMS = ["RS256"]
REQUIRED_CLAIMS = ["sub", "iss", "exp", "iat", "token_use", "client_id"]
DEFAULT_LEEWAY_SECONDS = 30
JWKS_CACHE_SECONDS = 3600  # Cognito signing keys rotate rarely
JWKS_TIMEOUT_SECONDS = 5  # keep well inside the 30 s API Gateway budget


@dataclass(frozen=True, slots=True)
class Principal:
    """The authenticated caller, as stated by a validated access token."""

    sub: str
    groups: frozenset[str] = field(default_factory=frozenset)


class InvalidTokenError(Exception):
    """The token is malformed, forged, expired, or not meant for this API (401)."""


class TokenValidationUnavailableError(Exception):
    """The signing keys could not be fetched; the token was not judged (503)."""


class SigningKeySource(Protocol):
    """Resolves the public key for a token by its kid. PyJWKClient implements it."""

    def get_signing_key_from_jwt(self, token: str) -> PyJWK: ...


def _require_settings(issuer: str, client_id: str) -> None:
    """Fail at startup, not on every request, when settings are missing
    (e.g. `make infra` has not written .env.local)."""
    if not issuer or not client_id:
        raise ValueError(
            "Cognito issuer and client_id must be set "
            "(TRIALRADAR_COGNITO_ISSUER, TRIALRADAR_COGNITO_CLIENT_ID)"
        )


class TokenValidator:
    def __init__(
        self,
        *,
        issuer: str,
        client_id: str,
        keys: SigningKeySource,
        leeway_seconds: int = DEFAULT_LEEWAY_SECONDS,
    ) -> None:
        _require_settings(issuer, client_id)
        self._issuer = issuer
        self._client_id = client_id
        self._keys = keys
        self._leeway = leeway_seconds

    @classmethod
    def for_cognito(cls, *, issuer: str, client_id: str, jwks_url: str) -> "TokenValidator":
        _require_settings(issuer, client_id)
        keys = PyJWKClient(
            jwks_url,
            cache_keys=True,
            lifespan=JWKS_CACHE_SECONDS,
            timeout=JWKS_TIMEOUT_SECONDS,
        )
        return cls(issuer=issuer, client_id=client_id, keys=keys)

    async def validate(self, token: str) -> Principal:
        """Return the principal for a valid access token.

        Raises InvalidTokenError for a bad token and TokenValidationUnavailableError
        when the JWKS cannot be fetched.
        """
        # The JWKS fetch is blocking network I/O (only on a cache miss).
        key = await asyncio.to_thread(self._signing_key, token)
        claims = self._decode(token, key)
        return self._principal(claims)

    def _signing_key(self, token: str) -> PyJWK:
        try:
            return self._keys.get_signing_key_from_jwt(token)
        except PyJWKClientConnectionError as exc:
            raise TokenValidationUnavailableError("JWKS endpoint unreachable") from exc
        except (PyJWKClientError, PyJWTError) as exc:
            # Malformed token, or a kid the pool does not publish.
            raise InvalidTokenError("no matching signing key") from exc

    def _decode(self, token: str, key: PyJWK) -> dict[str, Any]:
        try:
            claims: dict[str, Any] = jwt.decode(
                token,
                key.key,
                algorithms=ALGORITHMS,
                issuer=self._issuer,
                leeway=self._leeway,
                options={"verify_aud": False, "require": REQUIRED_CLAIMS},
            )
        except PyJWTError as exc:
            raise InvalidTokenError(str(exc)) from exc

        if claims["token_use"] != "access":
            raise InvalidTokenError("not an access token")
        if claims["client_id"] != self._client_id:
            raise InvalidTokenError("token issued to another client")
        return claims

    @staticmethod
    def _principal(claims: Mapping[str, Any]) -> Principal:
        sub = claims["sub"]
        groups = claims.get("cognito:groups", [])
        if not isinstance(sub, str) or not sub:
            raise InvalidTokenError("invalid sub claim")
        if not isinstance(groups, list) or not all(isinstance(g, str) for g in groups):
            raise InvalidTokenError("invalid cognito:groups claim")
        return Principal(sub=sub, groups=frozenset(groups))
