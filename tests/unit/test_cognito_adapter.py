"""CognitoIdentityProvider against a stubbed boto3 client: exact Cognito
parameters, and translation of Cognito error codes."""

from collections.abc import Iterator
from typing import Any

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from botocore.stub import Stubber

from trialradar.clients.cognito import CognitoIdentityProvider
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

CLIENT_ID = "client-id"
POOL_ID = "eu-central-1_pool"
EMAIL = "a@example.com"
PASSWORD = "Correct-horse-1"
SUB = "6f1c2a3e-0000-4000-8000-000000000001"

AUTH_RESULT = {
    "AccessToken": "access",
    "ExpiresIn": 3600,
    "TokenType": "Bearer",
    "RefreshToken": "refresh",
    "IdToken": "id",
}


@pytest.fixture
def cognito() -> Any:
    return boto3.client(
        "cognito-idp",
        region_name="eu-central-1",
        endpoint_url="http://cognito.invalid",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )


@pytest.fixture
def stub(cognito: Any) -> Iterator[Stubber]:
    with Stubber(cognito) as stubber:
        yield stubber
        stubber.assert_no_pending_responses()


def provider(cognito: Any, *, auto_confirm: bool = False) -> CognitoIdentityProvider:
    return CognitoIdentityProvider(
        client_id=CLIENT_ID, user_pool_id=POOL_ID, auto_confirm=auto_confirm, client=cognito
    )


SIGN_UP_PARAMS = {
    "ClientId": CLIENT_ID,
    "Username": EMAIL,
    "Password": PASSWORD,
    "UserAttributes": [{"Name": "email", "Value": EMAIL}],
}


async def test_sign_up_without_auto_confirm_leaves_user_unconfirmed(
    cognito: Any, stub: Stubber
) -> None:
    stub.add_response("sign_up", {"UserConfirmed": False, "UserSub": SUB}, SIGN_UP_PARAMS)

    result = await provider(cognito).sign_up(EMAIL, PASSWORD)

    assert result == SignUpResult(user_sub=SUB, confirmed=False)


async def test_sign_up_with_auto_confirm_confirms_as_admin(cognito: Any, stub: Stubber) -> None:
    stub.add_response("sign_up", {"UserConfirmed": False, "UserSub": SUB}, SIGN_UP_PARAMS)
    stub.add_response("admin_confirm_sign_up", {}, {"UserPoolId": POOL_ID, "Username": EMAIL})

    result = await provider(cognito, auto_confirm=True).sign_up(EMAIL, PASSWORD)

    assert result == SignUpResult(user_sub=SUB, confirmed=True)


async def test_auto_confirm_without_permission_fails_closed(cognito: Any, stub: Stubber) -> None:
    """On AWS the API role has no AdminConfirmSignUp: a wrong flag must error."""
    stub.add_response("sign_up", {"UserConfirmed": False, "UserSub": SUB}, SIGN_UP_PARAMS)
    stub.add_client_error("admin_confirm_sign_up", "AccessDeniedException", http_status_code=400)

    with pytest.raises(ClientError):
        await provider(cognito, auto_confirm=True).sign_up(EMAIL, PASSWORD)


async def test_confirm_sends_the_code(cognito: Any, stub: Stubber) -> None:
    stub.add_response(
        "confirm_sign_up",
        {},
        {"ClientId": CLIENT_ID, "Username": EMAIL, "ConfirmationCode": "123456"},
    )

    await provider(cognito).confirm(EMAIL, "123456")


async def test_login_uses_password_flow_and_returns_tokens(cognito: Any, stub: Stubber) -> None:
    stub.add_response(
        "initiate_auth",
        {"AuthenticationResult": AUTH_RESULT},
        {
            "ClientId": CLIENT_ID,
            "AuthFlow": "USER_PASSWORD_AUTH",
            "AuthParameters": {"USERNAME": EMAIL, "PASSWORD": PASSWORD},
        },
    )

    tokens = await provider(cognito).login(EMAIL, PASSWORD)

    assert tokens == TokenSet(
        access_token="access", expires_in=3600, refresh_token="refresh", id_token="id"
    )


async def test_refresh_returns_tokens_without_new_refresh_token(
    cognito: Any, stub: Stubber
) -> None:
    result = {k: v for k, v in AUTH_RESULT.items() if k != "RefreshToken"}
    stub.add_response(
        "initiate_auth",
        {"AuthenticationResult": result},
        {
            "ClientId": CLIENT_ID,
            "AuthFlow": "REFRESH_TOKEN_AUTH",
            "AuthParameters": {"REFRESH_TOKEN": "refresh"},
        },
    )

    tokens = await provider(cognito).refresh("refresh")

    assert tokens.refresh_token is None
    assert tokens.access_token == "access"


async def test_login_challenge_is_unsupported(cognito: Any, stub: Stubber) -> None:
    stub.add_response(
        "initiate_auth", {"ChallengeName": "NEW_PASSWORD_REQUIRED", "Session": "s" * 20}
    )

    with pytest.raises(UnsupportedChallengeError, match="NEW_PASSWORD_REQUIRED"):
        await provider(cognito).login(EMAIL, PASSWORD)


@pytest.mark.parametrize(
    ("operation", "code", "expected"),
    [
        ("sign_up", "UsernameExistsException", UserExistsError),
        ("sign_up", "InvalidPasswordException", InvalidSignUpError),
        ("sign_up", "InvalidParameterException", InvalidSignUpError),
        ("sign_up", "TooManyRequestsException", TooManyRequestsError),
        ("confirm", "CodeMismatchException", InvalidCodeError),
        ("confirm", "ExpiredCodeException", InvalidCodeError),
        ("confirm", "UserNotFoundException", InvalidCodeError),
        ("confirm", "NotAuthorizedException", InvalidCodeError),
        ("login", "NotAuthorizedException", InvalidCredentialsError),
        ("login", "UserNotFoundException", InvalidCredentialsError),
        ("login", "UserNotConfirmedException", UserNotConfirmedError),
        ("login", "PasswordResetRequiredException", UnsupportedChallengeError),
        ("login", "TooManyFailedAttemptsException", TooManyRequestsError),
        ("refresh", "NotAuthorizedException", InvalidCredentialsError),
        ("refresh", "LimitExceededException", TooManyRequestsError),
    ],
)
async def test_cognito_errors_are_translated(
    cognito: Any, stub: Stubber, operation: str, code: str, expected: type[IdentityError]
) -> None:
    boto_method = {
        "sign_up": "sign_up",
        "confirm": "confirm_sign_up",
        "login": "initiate_auth",
        "refresh": "initiate_auth",
    }[operation]
    stub.add_client_error(boto_method, code, "cognito says no", http_status_code=400)
    calls = {
        "sign_up": lambda p: p.sign_up(EMAIL, PASSWORD),
        "confirm": lambda p: p.confirm(EMAIL, "123456"),
        "login": lambda p: p.login(EMAIL, PASSWORD),
        "refresh": lambda p: p.refresh("refresh"),
    }

    with pytest.raises(expected) as raised:
        await calls[operation](provider(cognito))

    if expected is InvalidSignUpError:
        assert str(raised.value) == "cognito says no"
    else:
        assert str(raised.value) == expected.default_message


async def test_unexpected_cognito_errors_propagate(cognito: Any, stub: Stubber) -> None:
    stub.add_client_error("initiate_auth", "InternalErrorException", http_status_code=500)

    with pytest.raises(ClientError):
        await provider(cognito).login(EMAIL, PASSWORD)


def test_missing_settings_fail_at_construction(cognito: Any) -> None:
    with pytest.raises(ValueError, match="CLIENT_ID"):
        CognitoIdentityProvider(client_id="", user_pool_id=POOL_ID, client=cognito)
    with pytest.raises(ValueError, match="USER_POOL_ID"):
        CognitoIdentityProvider(
            client_id=CLIENT_ID, user_pool_id="", auto_confirm=True, client=cognito
        )


async def test_unreachable_cognito_is_unavailable_not_internal_error() -> None:
    # A real client against a closed local port: botocore's own connection error.
    unreachable = boto3.client(
        "cognito-idp",
        region_name="eu-central-1",
        endpoint_url="http://127.0.0.1:9",
        aws_access_key_id="test",
        aws_secret_access_key="test",
        config=Config(connect_timeout=1, retries={"max_attempts": 1}),
    )

    with pytest.raises(IdentityUnavailableError):
        await provider(unreachable).login(EMAIL, PASSWORD)


def test_default_client_uses_short_timeouts(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-central-1")
    adapter = CognitoIdentityProvider(client_id=CLIENT_ID, user_pool_id=POOL_ID)

    config = adapter._cognito.meta.config
    assert (config.connect_timeout, config.read_timeout) == (3, 5)
    assert config.retries == {"mode": "standard", "total_max_attempts": 3}
