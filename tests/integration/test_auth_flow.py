"""Sign-up, login and refresh through the real API against Cognito on Floci.

Needs `make up` and `make infra` (.env.local with auto-confirm). Run with
`make test-integration`, which points boto3 at Floci.
"""

import contextlib
import uuid
from collections.abc import Iterator
from typing import Any

import boto3
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, select

from trialradar.api import deps
from trialradar.api.app import create_app
from trialradar.auth.tokens import TokenValidator
from trialradar.config import get_settings
from trialradar.db import session as db_session
from trialradar.db.models import User

pytestmark = pytest.mark.integration

PASSWORD = "Correct-horse-1"


@pytest.fixture
def email() -> Iterator[str]:
    address = f"flow-{uuid.uuid4().hex[:8]}@example.com"
    yield address
    settings = get_settings()
    cognito = boto3.client("cognito-idp")
    with contextlib.suppress(cognito.exceptions.UserNotFoundException):
        cognito.admin_delete_user(UserPoolId=settings.cognito_user_pool_id, Username=address)


def clear_caches() -> None:
    for cached in (
        get_settings,
        db_session.get_engine,
        db_session._session_factory,
        deps._cognito,
        deps._token_validator,
    ):
        cached.cache_clear()


@pytest.fixture
def client(database_url: str, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    """The real app, using the throwaway test database instead of the dev one."""
    monkeypatch.setenv("TRIALRADAR_DATABASE_URL", database_url)
    clear_caches()
    with TestClient(create_app()) as test_client:
        yield test_client
    clear_caches()


def login(client: TestClient, email: str) -> dict[str, str]:
    response = client.post("/auth/login", json={"email": email, "password": PASSWORD})
    assert response.status_code == 200, response.text
    tokens: dict[str, str] = response.json()
    return tokens


async def test_sign_up_login_refresh_with_any_email_casing(client: TestClient, email: str) -> None:
    signup = client.post("/auth/signup", json={"email": email.upper(), "password": PASSWORD})
    assert signup.status_code == 201, signup.text
    assert signup.json()["confirmed"] is True

    duplicate = client.post("/auth/signup", json={"email": f" {email} ", "password": PASSWORD})
    assert duplicate.status_code == 409

    login = client.post("/auth/login", json={"email": email.title(), "password": PASSWORD})
    assert login.status_code == 200, login.text
    tokens = login.json()

    settings = get_settings()
    validator = TokenValidator.for_cognito(
        issuer=settings.cognito_issuer,
        client_id=settings.cognito_client_id,
        jwks_url=settings.jwks_url,
    )
    principal = await validator.validate(tokens["access_token"])
    assert principal.sub == signup.json()["user_sub"]

    refreshed = client.post("/auth/refresh", json={"refresh_token": tokens["refresh_token"]})
    assert refreshed.status_code == 200, refreshed.text
    assert (await validator.validate(refreshed.json()["access_token"])).sub == principal.sub


def test_wrong_password_is_unauthorized(client: TestClient, email: str) -> None:
    client.post("/auth/signup", json={"email": email, "password": PASSWORD})

    response = client.post("/auth/login", json={"email": email, "password": "Wrong-horse-1"})

    assert response.status_code == 401
    assert response.json() == {"detail": "Incorrect email or password."}


def test_invalid_refresh_token_is_unauthorized(client: TestClient) -> None:
    response = client.post("/auth/refresh", json={"refresh_token": "not-a-refresh-token"})

    assert response.status_code == 401


async def test_me_creates_the_user_row_once(
    client: TestClient, email: str, session_factory: Any
) -> None:
    signup = client.post("/auth/signup", json={"email": email, "password": PASSWORD})
    sub = signup.json()["user_sub"]
    headers = {"Authorization": f"Bearer {login(client, email)['access_token']}"}

    first = client.get("/auth/me", headers=headers)
    second = client.get("/auth/me", headers=headers)

    assert first.status_code == 200, first.text
    assert first.json() == second.json()
    assert first.json()["sub"] == sub
    assert first.json()["is_admin"] is False
    async with session_factory() as session:
        rows = await session.scalar(
            select(func.count()).select_from(User).where(User.cognito_sub == sub)
        )
    assert rows == 1


def test_admin_group_shows_after_next_login(client: TestClient, email: str) -> None:
    client.post("/auth/signup", json={"email": email, "password": PASSWORD})
    boto3.client("cognito-idp").admin_add_user_to_group(
        UserPoolId=get_settings().cognito_user_pool_id, Username=email, GroupName="admin"
    )

    headers = {"Authorization": f"Bearer {login(client, email)['access_token']}"}
    me = client.get("/auth/me", headers=headers)

    assert me.json()["is_admin"] is True
    assert me.json()["groups"] == ["admin"]


def test_me_without_token_is_unauthorized(client: TestClient) -> None:
    assert client.get("/auth/me").status_code == 401
