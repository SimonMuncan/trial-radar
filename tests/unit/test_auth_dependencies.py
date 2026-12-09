"""Authentication dependencies: bearer token → principal → user → admin check.

The token validator and the user lookup are replaced; token validation itself is
covered in test_tokens.py and the users row in tests/integration.
"""

import uuid
from collections.abc import Iterator

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from trialradar.api.app import create_app
from trialradar.api.deps import (
    AdminUser,
    CurrentUser,
    current_user,
    get_token_validator,
)
from trialradar.auth.tokens import (
    InvalidTokenError,
    Principal,
    TokenValidationUnavailableError,
)

SUB = "6f1c2a3e-0000-4000-8000-000000000001"
USER_ID = uuid.UUID("00000000-0000-4000-8000-0000000000aa")


class FakeValidator:
    def __init__(self) -> None:
        self.groups: frozenset[str] = frozenset()
        self.error: Exception | None = None
        self.seen: list[str] = []

    async def validate(self, token: str) -> Principal:
        self.seen.append(token)
        if self.error is not None:
            raise self.error
        return Principal(sub=SUB, groups=self.groups)


def app_with_admin_route() -> FastAPI:
    app = create_app()

    @app.get("/admin-only")
    async def admin_only(user: AdminUser) -> dict[str, str]:
        return {"sub": user.sub}

    return app


@pytest.fixture
def validator() -> FakeValidator:
    return FakeValidator()


@pytest.fixture
def client(validator: FakeValidator) -> Iterator[TestClient]:
    app = app_with_admin_route()
    app.dependency_overrides[get_token_validator] = lambda: validator
    with TestClient(app) as test_client:
        yield test_client


def as_user(client: TestClient, groups: frozenset[str]) -> None:
    """Skip the token and the database: the caller is this user."""
    app = client.app
    assert isinstance(app, FastAPI)
    app.dependency_overrides[current_user] = lambda: CurrentUser(id=USER_ID, sub=SUB, groups=groups)


def test_missing_token_is_unauthorized_with_bearer_challenge(client: TestClient) -> None:
    response = client.get("/auth/me")

    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"
    assert response.json() == {"detail": "Missing bearer token."}


def test_non_bearer_scheme_is_unauthorized(client: TestClient) -> None:
    response = client.get("/auth/me", headers={"Authorization": "Basic dXNlcjpwYXNz"})

    assert response.status_code == 401


def test_invalid_token_is_unauthorized(client: TestClient, validator: FakeValidator) -> None:
    validator.error = InvalidTokenError("expired")

    response = client.get("/auth/me", headers={"Authorization": "Bearer bad"})

    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"
    assert response.json() == {"detail": "Invalid or expired token."}
    assert validator.seen == ["bad"]


def test_unreachable_jwks_is_service_unavailable(
    client: TestClient, validator: FakeValidator
) -> None:
    validator.error = TokenValidationUnavailableError("down")

    response = client.get("/auth/me", headers={"Authorization": "Bearer token"})

    assert response.status_code == 503


def test_me_returns_the_current_user(client: TestClient) -> None:
    as_user(client, frozenset({"beta", "admin"}))

    response = client.get("/auth/me")

    assert response.status_code == 200
    assert response.json() == {
        "id": str(USER_ID),
        "sub": SUB,
        "groups": ["admin", "beta"],
        "is_admin": True,
    }


def test_admin_route_rejects_non_admin(client: TestClient) -> None:
    as_user(client, frozenset({"beta"}))

    response = client.get("/admin-only")

    assert response.status_code == 403


def test_admin_route_allows_admin_group(client: TestClient) -> None:
    as_user(client, frozenset({"admin"}))

    response = client.get("/admin-only")

    assert response.status_code == 200
    assert response.json() == {"sub": SUB}


def test_openapi_declares_bearer_auth_for_protected_routes_only(client: TestClient) -> None:
    schema = client.get("/openapi.json").json()

    assert schema["components"]["securitySchemes"]["HTTPBearer"]["scheme"] == "bearer"
    assert schema["paths"]["/auth/me"]["get"]["security"] == [{"HTTPBearer": []}]
    assert "security" not in schema["paths"]["/auth/login"]["post"]
    assert "security" not in schema["paths"]["/health"]["get"]


@pytest.mark.parametrize("missing", ["TRIALRADAR_COGNITO_CLIENT_ID", "TRIALRADAR_COGNITO_ISSUER"])
def test_app_refuses_to_start_without_cognito_settings(
    monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    monkeypatch.setenv(missing, "")

    with pytest.raises(ValueError, match="TRIALRADAR_COGNITO"):
        create_app()
