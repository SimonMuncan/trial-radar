"""The access line (one record per request), 5xx causes, and what must never be logged."""

import json
import logging
import uuid
from collections.abc import AsyncIterator, Iterator
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from mangum import Mangum

from trialradar.api import deps
from trialradar.api.app import create_app
from trialradar.api.deps import get_identity_provider, get_session, get_token_validator
from trialradar.auth.tokens import Principal, TokenValidationUnavailableError
from trialradar.clients.ports import IdentityUnavailableError, SignUpResult, TokenSet

SUB = "6f1c2a3e-0000-4000-8000-000000000001"
USER_ID = uuid.UUID("00000000-0000-4000-8000-0000000000aa")
EMAIL = "secret.person@example.com"
PASSWORD = "Correct-horse-1"
ACCESS_TOKEN = "access-token-value"
REFRESH_TOKEN = "refresh-token-value"
ID_TOKEN = "id-token-value"


class FakeIdentity:
    def __init__(self) -> None:
        self.error: Exception | None = None

    async def sign_up(self, email: str, password: str) -> SignUpResult:
        if self.error:
            raise self.error
        return SignUpResult(user_sub=SUB, confirmed=True)

    async def confirm(self, email: str, code: str) -> None:
        return None

    async def login(self, email: str, password: str) -> TokenSet:
        return TokenSet(
            access_token=ACCESS_TOKEN,
            expires_in=3600,
            refresh_token=REFRESH_TOKEN,
            id_token=ID_TOKEN,
        )

    async def refresh(self, refresh_token: str) -> TokenSet:
        return TokenSet(access_token=ACCESS_TOKEN, expires_in=3600, id_token=ID_TOKEN)


class FakeValidator:
    def __init__(self) -> None:
        self.error: Exception | None = None

    async def validate(self, token: str) -> Principal:
        if self.error:
            raise self.error
        return Principal(sub=SUB, groups=frozenset())


class FakeSession:
    async def commit(self) -> None:
        return None


@pytest.fixture
def identity() -> FakeIdentity:
    return FakeIdentity()


@pytest.fixture
def validator() -> FakeValidator:
    return FakeValidator()


@pytest.fixture
def app(
    identity: FakeIdentity, validator: FakeValidator, monkeypatch: pytest.MonkeyPatch
) -> FastAPI:
    """The real app and the real current_user; only Cognito and the database are fakes."""

    async def fake_session() -> AsyncIterator[FakeSession]:
        yield FakeSession()

    async def fake_get_or_create_user(session: Any, cognito_sub: str) -> SimpleNamespace:
        return SimpleNamespace(id=USER_ID)

    monkeypatch.setattr(deps, "get_or_create_user", fake_get_or_create_user)
    application = create_app()

    @application.get("/boom")
    async def boom() -> None:
        raise RuntimeError("unexpected")

    application.dependency_overrides[get_identity_provider] = lambda: identity
    application.dependency_overrides[get_token_validator] = lambda: validator
    application.dependency_overrides[get_session] = fake_session
    return application


@pytest.fixture
def client(app: FastAPI) -> Iterator[TestClient]:
    with TestClient(app, raise_server_exceptions=False) as test_client:
        yield test_client


@pytest.fixture
def logs(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    """Read logs.records inside the test: caplog keeps one list per test phase."""
    caplog.set_level(logging.DEBUG)
    return caplog


def access_lines(records: list[logging.LogRecord]) -> list[logging.LogRecord]:
    return [r for r in records if r.name == "trialradar.access"]


def test_one_access_line_per_request_with_its_fields(
    client: TestClient, logs: pytest.LogCaptureFixture
) -> None:
    client.get("/health")

    [line] = access_lines(logs.records)
    assert line.levelno == logging.INFO
    assert line.getMessage() == "request"
    assert line.method == "GET"  # type: ignore[attr-defined]
    assert line.route == "/health"  # type: ignore[attr-defined]
    assert line.status == 200  # type: ignore[attr-defined]
    assert isinstance(line.duration_ms, float)  # type: ignore[attr-defined]
    assert line.user_id is None  # type: ignore[attr-defined]
    assert line.api_request_id is None  # type: ignore[attr-defined]


def test_route_is_the_template_and_unmatched_paths_log_no_path(
    client: TestClient, logs: pytest.LogCaptureFixture
) -> None:
    client.get("/no/such/path?email=x@example.com")

    [line] = access_lines(logs.records)
    assert line.status == 404  # type: ignore[attr-defined]
    assert line.route is None  # type: ignore[attr-defined]


def test_authenticated_request_logs_our_user_id_not_the_cognito_sub(
    client: TestClient, logs: pytest.LogCaptureFixture
) -> None:
    response = client.get("/auth/me", headers={"Authorization": f"Bearer {ACCESS_TOKEN}"})
    assert response.status_code == 200

    [line] = access_lines(logs.records)
    assert line.route == "/auth/me"  # type: ignore[attr-defined]
    assert line.user_id == str(USER_ID)  # type: ignore[attr-defined]
    assert SUB not in json.dumps(line.__dict__, default=str)


def test_rejected_request_has_no_user_id(
    client: TestClient, logs: pytest.LogCaptureFixture
) -> None:
    client.get("/auth/me")

    [line] = access_lines(logs.records)
    assert line.status == 401  # type: ignore[attr-defined]
    assert line.user_id is None  # type: ignore[attr-defined]


def test_unhandled_error_is_logged_as_status_500(
    client: TestClient, logs: pytest.LogCaptureFixture
) -> None:
    assert client.get("/boom").status_code == 500

    [line] = access_lines(logs.records)
    assert line.status == 500  # type: ignore[attr-defined]
    assert line.route == "/boom"  # type: ignore[attr-defined]


def test_on_lambda_the_line_carries_the_gateway_request_id(
    app: FastAPI, logs: pytest.LogCaptureFixture
) -> None:
    event = {
        "version": "2.0",
        "routeKey": "$default",
        "rawPath": "/health",
        "rawQueryString": "",
        "headers": {"host": "api.test"},
        "isBase64Encoded": False,
        "requestContext": {
            "http": {
                "method": "GET",
                "path": "/health",
                "protocol": "HTTP/1.1",
                "sourceIp": "127.0.0.1",
                "userAgent": "pytest",
            },
            "stage": "$default",
            "requestId": "gateway-request-1",
            "accountId": "000000000000",
            "apiId": "local",
            "domainName": "api.test",
            "timeEpoch": 0,
        },
    }

    Mangum(app, lifespan="off")(event, SimpleNamespace())

    [line] = access_lines(logs.records)
    assert line.api_request_id == "gateway-request-1"  # type: ignore[attr-defined]


def test_identity_outage_logs_its_cause(
    client: TestClient, identity: FakeIdentity, logs: pytest.LogCaptureFixture
) -> None:
    identity.error = IdentityUnavailableError("Cognito unreachable")

    response = client.post("/auth/signup", json={"email": EMAIL, "password": PASSWORD})

    assert response.status_code == 503
    [cause] = [r for r in logs.records if r.name == "trialradar.api.errors"]
    assert cause.levelno == logging.WARNING
    assert cause.exc_info is not None


def test_token_validation_outage_logs_its_cause(
    client: TestClient, validator: FakeValidator, logs: pytest.LogCaptureFixture
) -> None:
    validator.error = TokenValidationUnavailableError("JWKS unreachable")

    response = client.get("/auth/me", headers={"Authorization": f"Bearer {ACCESS_TOKEN}"})

    assert response.status_code == 503
    [cause] = [r for r in logs.records if r.name == "trialradar.api.deps"]
    assert cause.levelno == logging.WARNING
    assert cause.exc_info is not None


def test_no_email_password_token_or_sub_in_any_log_record(
    client: TestClient, logs: pytest.LogCaptureFixture
) -> None:
    body = {"email": EMAIL, "password": PASSWORD}
    client.post("/auth/signup", json=body)
    client.post("/auth/login", json=body)
    client.post("/auth/refresh", json={"refresh_token": REFRESH_TOKEN})
    client.get("/auth/me", headers={"Authorization": f"Bearer {ACCESS_TOKEN}"})

    assert len(access_lines(logs.records)) == 4
    logged = json.dumps([{**r.__dict__, "msg": r.getMessage()} for r in logs.records], default=str)
    for secret in (EMAIL, PASSWORD, ACCESS_TOKEN, REFRESH_TOKEN, ID_TOKEN, SUB):
        assert secret not in logged
