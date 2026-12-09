from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from trialradar.api.app import create_app
from trialradar.api.deps import get_identity_provider
from trialradar.clients.ports import (
    IdentityError,
    IdentityUnavailableError,
    InvalidCodeError,
    InvalidCredentialsError,
    InvalidSignUpError,
    SignUpResult,
    TokenSet,
    TooManyRequestsError,
    UnsupportedChallengeError,
    UserExistsError,
    UserNotConfirmedError,
)

SUB = "6f1c2a3e-0000-4000-8000-000000000001"
PASSWORD = "Correct-horse-1"


class FakeIdentityProvider:
    def __init__(self) -> None:
        self.calls: list[tuple[str, ...]] = []
        self.error: IdentityError | None = None

    def _record(self, *call: str) -> None:
        self.calls.append(call)
        if self.error is not None:
            raise self.error

    async def sign_up(self, email: str, password: str) -> SignUpResult:
        self._record("sign_up", email, password)
        return SignUpResult(user_sub=SUB, confirmed=True)

    async def confirm(self, email: str, code: str) -> None:
        self._record("confirm", email, code)

    async def login(self, email: str, password: str) -> TokenSet:
        self._record("login", email, password)
        return TokenSet(
            access_token="access", expires_in=3600, refresh_token="refresh", id_token="id"
        )

    async def refresh(self, refresh_token: str) -> TokenSet:
        self._record("refresh", refresh_token)
        return TokenSet(access_token="access-2", expires_in=3600, id_token="id-2")


@pytest.fixture
def identity() -> FakeIdentityProvider:
    return FakeIdentityProvider()


@pytest.fixture
def client(identity: FakeIdentityProvider) -> Iterator[TestClient]:
    app = create_app()
    app.dependency_overrides[get_identity_provider] = lambda: identity
    with TestClient(app) as test_client:
        yield test_client


def test_signup_returns_created_user(client: TestClient, identity: FakeIdentityProvider) -> None:
    response = client.post("/auth/signup", json={"email": "a@example.com", "password": PASSWORD})

    assert response.status_code == 201
    assert response.json() == {"user_sub": SUB, "confirmed": True}
    assert identity.calls == [("sign_up", "a@example.com", PASSWORD)]


@pytest.mark.parametrize("raw", ["  Simon.Muncan@Example.COM ", "SIMON.MUNCAN@example.com"])
def test_email_is_trimmed_and_lowercased(
    client: TestClient, identity: FakeIdentityProvider, raw: str
) -> None:
    client.post("/auth/login", json={"email": raw, "password": PASSWORD})

    assert identity.calls == [("login", "simon.muncan@example.com", PASSWORD)]


@pytest.mark.parametrize(
    "body",
    [
        {"email": "not-an-email", "password": PASSWORD},
        {"email": "a@example.com", "password": ""},
        {"email": "a@example.com"},
        {"email": "a@example.com", "password": "x" * 257},
    ],
)
def test_invalid_request_is_rejected_before_cognito(
    client: TestClient, identity: FakeIdentityProvider, body: dict[str, str]
) -> None:
    response = client.post("/auth/signup", json=body)

    assert response.status_code == 422
    assert identity.calls == []


def test_confirm_returns_no_content(client: TestClient, identity: FakeIdentityProvider) -> None:
    response = client.post("/auth/confirm", json={"email": "A@example.com", "code": "123456"})

    assert response.status_code == 204
    assert identity.calls == [("confirm", "a@example.com", "123456")]


def test_login_returns_bearer_tokens(client: TestClient) -> None:
    response = client.post("/auth/login", json={"email": "a@example.com", "password": PASSWORD})

    assert response.status_code == 200
    assert response.json() == {
        "access_token": "access",
        "id_token": "id",
        "refresh_token": "refresh",
        "expires_in": 3600,
        "token_type": "Bearer",
    }


def test_refresh_returns_new_tokens_without_refresh_token(
    client: TestClient, identity: FakeIdentityProvider
) -> None:
    response = client.post("/auth/refresh", json={"refresh_token": "refresh"})

    assert response.status_code == 200
    assert response.json()["access_token"] == "access-2"
    assert response.json()["refresh_token"] is None
    assert identity.calls == [("refresh", "refresh")]


@pytest.mark.parametrize(
    ("error", "status"),
    [
        (UserExistsError(), 409),
        (InvalidSignUpError("Password did not conform with policy"), 400),
        (InvalidCodeError(), 400),
        (InvalidCredentialsError(), 401),
        (UserNotConfirmedError(), 403),
        (UnsupportedChallengeError(), 403),
        (TooManyRequestsError(), 429),
        (IdentityUnavailableError(), 503),
    ],
)
def test_identity_errors_map_to_status_codes(
    client: TestClient, identity: FakeIdentityProvider, error: IdentityError, status: int
) -> None:
    identity.error = error

    response = client.post("/auth/login", json={"email": "a@example.com", "password": PASSWORD})

    assert response.status_code == status
    assert response.json() == {"detail": str(error)}


def test_password_is_not_in_request_model_repr() -> None:
    from trialradar.api.routers.auth import Credentials

    credentials = Credentials.model_validate({"email": "a@example.com", "password": PASSWORD})

    assert PASSWORD not in repr(credentials)


def test_oversized_refresh_token_is_rejected_before_cognito(
    client: TestClient, identity: FakeIdentityProvider
) -> None:
    response = client.post("/auth/refresh", json={"refresh_token": "x" * 4097})

    assert response.status_code == 422
    assert identity.calls == []


def test_signup_with_weak_password_lists_missing_requirements(
    client: TestClient, identity: FakeIdentityProvider
) -> None:
    response = client.post("/auth/signup", json={"email": "a@example.com", "password": "short"})

    assert response.status_code == 422
    error = response.json()["detail"][0]
    assert error["loc"] == ["body", "password"]
    assert error["msg"] == (
        "Password requirements not met: at least 12 characters, "
        "an uppercase letter (A-Z), a number (0-9)."
    )
    assert identity.calls == []


def test_login_does_not_apply_the_signup_password_policy(
    client: TestClient, identity: FakeIdentityProvider
) -> None:
    """A policy change must not lock out users with older passwords."""
    response = client.post("/auth/login", json={"email": "a@example.com", "password": "short"})

    assert response.status_code == 200
    assert identity.calls == [("login", "a@example.com", "short")]


def test_signup_password_requirements_are_documented(client: TestClient) -> None:
    schema = client.get("/openapi.json").json()["components"]["schemas"]["SignUpRequest"]

    assert schema["properties"]["password"]["description"].startswith(
        "Requirements: at least 12 characters"
    )
