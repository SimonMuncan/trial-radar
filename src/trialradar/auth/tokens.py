"""Cognito access token validation.

Checks: signature via the pool's JWKS (keys cached), iss, exp,
token_use == "access" and client_id. Cognito access tokens carry no aud claim,
so audience verification must be disabled and client_id checked instead.
"""

from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class Principal:
    sub: str
    groups: frozenset[str] = field(default_factory=frozenset)


class InvalidTokenError(Exception):
    pass


class TokenValidator:
    def __init__(self, issuer: str, client_id: str) -> None:
        self._issuer = issuer
        self._client_id = client_id

    @property
    def jwks_url(self) -> str:
        return f"{self._issuer}/.well-known/jwks.json"

    def validate(self, token: str) -> Principal:
        """Return the principal for a valid access token, else raise InvalidTokenError."""
        raise NotImplementedError
