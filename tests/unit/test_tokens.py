"""TokenValidator against tokens shaped like Cognito's, signed with a test key.

The JWKS is served by a real PyJWKClient whose HTTP fetch is replaced, so key
lookup by kid and caching are PyJWT's own behavior.
"""

import base64
import hashlib
import hmac
import json
import time
from typing import Any

import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt import PyJWKClient
from jwt.algorithms import RSAAlgorithm
from jwt.exceptions import PyJWKClientConnectionError

from trialradar.auth.tokens import (
    InvalidTokenError,
    Principal,
    TokenValidationUnavailableError,
    TokenValidator,
)

ISSUER = "https://cognito-idp.eu-central-1.amazonaws.com/eu-central-1_test"
CLIENT_ID = "test-client-id"
KID = "test-kid"
SUB = "6f1c2a3e-0000-4000-8000-000000000001"

POOL_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
FORGED_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)


def jwks(*keys: tuple[str, rsa.RSAPrivateKey]) -> dict[str, Any]:
    entries = []
    for kid, private_key in keys:
        jwk = RSAAlgorithm.to_jwk(private_key.public_key(), as_dict=True)
        entries.append({**jwk, "kid": kid, "alg": "RS256", "use": "sig"})
    return {"keys": entries}


class StaticJWKSClient(PyJWKClient):
    def __init__(self, jwk_set: dict[str, Any] | None = None, *, reachable: bool = True) -> None:
        super().__init__("http://jwks.invalid/.well-known/jwks.json", cache_keys=True)
        self.jwk_set = jwk_set if jwk_set is not None else jwks((KID, POOL_KEY))
        self.reachable = reachable
        self.fetches = 0

    def fetch_data(self) -> Any:
        self.fetches += 1
        if not self.reachable:
            raise PyJWKClientConnectionError("connection refused")
        return self.jwk_set


def access_claims(**overrides: Any) -> dict[str, Any]:
    now = int(time.time())
    claims: dict[str, Any] = {
        "sub": SUB,
        "iss": ISSUER,
        "client_id": CLIENT_ID,
        "token_use": "access",
        "scope": "aws.cognito.signin.user.admin",
        "auth_time": now,
        "iat": now,
        "exp": now + 3600,
        "jti": "jti-1",
        "username": SUB,
    }
    claims.update(overrides)
    return {k: v for k, v in claims.items() if v is not None}


def sign(
    claims: dict[str, Any],
    *,
    key: rsa.RSAPrivateKey = POOL_KEY,
    kid: str = KID,
) -> str:
    return jwt.encode(claims, key, algorithm="RS256", headers={"kid": kid})


def validator(keys: PyJWKClient | None = None) -> TokenValidator:
    return TokenValidator(issuer=ISSUER, client_id=CLIENT_ID, keys=keys or StaticJWKSClient())


async def test_valid_access_token_returns_principal_with_groups() -> None:
    token = sign(access_claims(**{"cognito:groups": ["admin", "beta"]}))

    principal = await validator().validate(token)

    assert principal == Principal(sub=SUB, groups=frozenset({"admin", "beta"}))


async def test_token_without_groups_has_no_groups() -> None:
    principal = await validator().validate(sign(access_claims()))

    assert principal.groups == frozenset()


async def test_expired_within_leeway_is_accepted() -> None:
    token = sign(access_claims(exp=int(time.time()) - 10))

    assert (await validator().validate(token)).sub == SUB


async def test_expired_beyond_leeway_is_rejected() -> None:
    token = sign(access_claims(exp=int(time.time()) - 60))

    with pytest.raises(InvalidTokenError):
        await validator().validate(token)


@pytest.mark.parametrize(
    ("claims", "reason"),
    [
        (access_claims(iss="https://cognito-idp.eu-central-1.amazonaws.com/other"), "issuer"),
        (access_claims(token_use="id", aud=CLIENT_ID), "id token"),
        (access_claims(client_id="another-client"), "client"),
        (access_claims(client_id=None), "missing client_id"),
        (access_claims(token_use=None), "missing token_use"),
        (access_claims(exp=None), "missing exp"),
        (access_claims(sub=""), "empty sub"),
        (access_claims(**{"cognito:groups": "admin"}), "groups not a list"),
    ],
)
async def test_rejects_claims(claims: dict[str, Any], reason: str) -> None:
    with pytest.raises(InvalidTokenError):
        await validator().validate(sign(claims))


async def test_rejects_signature_from_another_key_with_the_pool_kid() -> None:
    forged = sign(access_claims(**{"cognito:groups": ["admin"]}), key=FORGED_KEY)

    with pytest.raises(InvalidTokenError):
        await validator().validate(forged)


async def test_rejects_unknown_kid() -> None:
    token = sign(access_claims(), kid="rotated-away")

    with pytest.raises(InvalidTokenError):
        await validator().validate(token)


async def test_rejects_unsigned_token() -> None:
    token = jwt.encode(access_claims(), key=None, algorithm="none", headers={"kid": KID})

    with pytest.raises(InvalidTokenError):
        await validator().validate(token)


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


async def test_rejects_hmac_token_keyed_with_the_public_key() -> None:
    """Algorithm confusion: an attacker signs HS256 using the published RSA public
    key as the HMAC secret. Built by hand because PyJWT refuses to create it."""
    public_pem = POOL_KEY.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    header = b64url(json.dumps({"alg": "HS256", "typ": "JWT", "kid": KID}).encode())
    payload = b64url(json.dumps(access_claims(**{"cognito:groups": ["admin"]})).encode())
    signing_input = f"{header}.{payload}".encode()
    signature = b64url(hmac.new(public_pem, signing_input, hashlib.sha256).digest())

    with pytest.raises(InvalidTokenError):
        await validator().validate(f"{header}.{payload}.{signature}")


@pytest.mark.parametrize("token", ["", "not-a-jwt", "a.b.c"])
async def test_rejects_malformed_tokens(token: str) -> None:
    with pytest.raises(InvalidTokenError):
        await validator().validate(token)


async def test_keys_are_fetched_once_and_cached() -> None:
    keys = StaticJWKSClient()
    tokens_validator = validator(keys)

    for _ in range(3):
        await tokens_validator.validate(sign(access_claims()))

    assert keys.fetches == 1


async def test_unreachable_jwks_is_not_reported_as_invalid_token() -> None:
    keys = StaticJWKSClient(reachable=False)

    with pytest.raises(TokenValidationUnavailableError):
        await validator(keys).validate(sign(access_claims()))


@pytest.mark.parametrize(
    ("issuer", "client_id"),
    [("", CLIENT_ID), (ISSUER, ""), ("", "")],
)
def test_missing_settings_fail_at_construction(issuer: str, client_id: str) -> None:
    with pytest.raises(ValueError, match="TRIALRADAR_COGNITO"):
        TokenValidator.for_cognito(
            issuer=issuer, client_id=client_id, jwks_url=f"{issuer}/.well-known/jwks.json"
        )
