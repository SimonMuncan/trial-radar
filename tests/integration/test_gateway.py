"""The API through API Gateway on Floci: public routes, the JWT authorizer, and
the api Lambda behind them.

Needs `make up`, `make infra` (writes API_URL to .env.local) and `make migrate`.
Gateway rejections have the body {"message": ...}; FastAPI answers {"detail": ...}.
A gateway-shaped 401/403 therefore proves the Lambda was not invoked.
"""

import contextlib
import uuid
from collections.abc import Iterator
from pathlib import Path

import boto3
import pytest
import requests

from trialradar.config import get_settings

pytestmark = pytest.mark.integration

ENV_LOCAL = Path(__file__).resolve().parents[2] / ".env.local"
PASSWORD = "Correct-horse-1"
GATEWAY_UNAUTHORIZED = {"message": "Unauthorized"}
GATEWAY_FORBIDDEN = {"message": "Forbidden"}


@pytest.fixture(scope="module")
def api_url() -> str:
    for line in ENV_LOCAL.read_text().splitlines():
        if line.startswith("API_URL="):
            return line.removeprefix("API_URL=").strip()
    pytest.fail("API_URL missing from .env.local: run make infra")


@pytest.fixture
def email() -> Iterator[str]:
    address = f"gateway-{uuid.uuid4().hex[:8]}@example.com"
    yield address
    cognito = boto3.client("cognito-idp")
    with contextlib.suppress(cognito.exceptions.UserNotFoundException):
        cognito.admin_delete_user(UserPoolId=get_settings().cognito_user_pool_id, Username=address)


def get(url: str, token: str | None = None) -> requests.Response:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return requests.get(url, headers=headers, timeout=30)


def post(url: str, body: dict[str, str]) -> requests.Response:
    return requests.post(url, json=body, timeout=30)


@pytest.mark.parametrize("path", ["/health", "/docs", "/openapi.json"])
def test_public_get_routes_need_no_token(api_url: str, path: str) -> None:
    assert get(f"{api_url}{path}").status_code == 200


def test_public_auth_routes_reach_the_lambda_without_token(api_url: str) -> None:
    response = post(
        f"{api_url}/auth/login", {"email": "nobody@example.com", "password": "Wrong-horse-1"}
    )

    assert response.status_code == 401
    assert response.json() == {"detail": "Incorrect email or password."}  # FastAPI's answer


@pytest.mark.parametrize("path", ["/auth/me", "/anything-else"])
def test_gateway_rejects_missing_token_before_the_lambda(api_url: str, path: str) -> None:
    response = get(f"{api_url}{path}")

    assert response.status_code == 401
    assert response.json() == GATEWAY_UNAUTHORIZED


def test_gateway_rejects_invalid_token_before_the_lambda(api_url: str) -> None:
    response = get(f"{api_url}/auth/me", token="not-a-jwt")

    assert response.status_code == 401
    assert response.json() == GATEWAY_UNAUTHORIZED


def test_full_flow_through_the_gateway(api_url: str, email: str) -> None:
    signup = post(f"{api_url}/auth/signup", {"email": email, "password": PASSWORD})
    assert signup.status_code == 201, signup.text

    login = post(f"{api_url}/auth/login", {"email": email.upper(), "password": PASSWORD})
    assert login.status_code == 200, login.text
    tokens = login.json()

    me = get(f"{api_url}/auth/me", token=tokens["access_token"])
    assert me.status_code == 200, me.text
    assert me.json()["sub"] == signup.json()["user_sub"]

    refreshed = post(f"{api_url}/auth/refresh", {"refresh_token": tokens["refresh_token"]})
    assert refreshed.status_code == 200, refreshed.text


def test_gateway_rejects_id_tokens_by_scope(api_url: str, email: str) -> None:
    post(f"{api_url}/auth/signup", {"email": email, "password": PASSWORD})
    id_token = post(f"{api_url}/auth/login", {"email": email, "password": PASSWORD}).json()[
        "id_token"
    ]

    response = get(f"{api_url}/auth/me", token=id_token)

    assert response.status_code == 403
    assert response.json() == GATEWAY_FORBIDDEN


def test_topics_and_bundles_through_the_gateway(api_url: str, email: str) -> None:
    """Reads only: the deployed api Lambda builds its topic service (ingest
    queue URL) and reaches the seeded topics and bundles. Following is covered
    against the test database; here it would start real loads."""
    post(f"{api_url}/auth/signup", {"email": email, "password": PASSWORD})
    token = post(f"{api_url}/auth/login", {"email": email, "password": PASSWORD}).json()[
        "access_token"
    ]

    search = get(f"{api_url}/topics?q=gout", token=token)
    bundles = get(f"{api_url}/bundles", token=token)

    assert search.status_code == 200, search.text
    assert "D006073" in [topic["mesh_id"] for topic in search.json()]
    assert bundles.status_code == 200, bundles.text
    assert "rheumatology" in [bundle["slug"] for bundle in bundles.json()]
