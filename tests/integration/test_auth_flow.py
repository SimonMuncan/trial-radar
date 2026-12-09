"""Sign-up, login and refresh through the real API against Cognito on Floci.

Needs `make up` and `make infra` (.env.local with auto-confirm). Run with
`make test-integration`, which points boto3 at Floci.
"""

import contextlib
import uuid
from collections.abc import Iterator

import boto3
import pytest
from fastapi.testclient import TestClient

from trialradar.api.app import create_app
from trialradar.auth.tokens import TokenValidator
from trialradar.config import get_settings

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


@pytest.fixture
def client() -> Iterator[TestClient]:
    with TestClient(create_app()) as test_client:
        yield test_client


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
