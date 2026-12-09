"""Cognito user pool adapter for the IdentityProvider port.

boto3 is synchronous, so every call runs in a worker thread. Cognito error codes
are translated to IdentityError subclasses; any other failure propagates as an
internal error. Emails arrive already normalized by the API layer.
"""

import asyncio
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, HTTPClientError
from botocore.exceptions import ConnectionError as BotoConnectionError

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

if TYPE_CHECKING:
    from types_boto3_cognito_idp import CognitoIdentityProviderClient

ErrorMap = Mapping[str, type[IdentityError]]

# botocore defaults (60 s connect, 60 s read, retries) could hold a request far
# past the 30 s API Gateway limit. Worst case here: 3 calls x (3 s + 5 s) plus
# backoff, about 27 s.
CLIENT_CONFIG = Config(
    connect_timeout=3,
    read_timeout=5,
    retries={"mode": "standard", "total_max_attempts": 3},  # 3 calls in total, not 3 retries
)

THROTTLING: ErrorMap = {
    "TooManyRequestsException": TooManyRequestsError,
    "LimitExceededException": TooManyRequestsError,
    "TooManyFailedAttemptsException": TooManyRequestsError,
}

SIGN_UP_ERRORS: ErrorMap = {
    **THROTTLING,
    "UsernameExistsException": UserExistsError,
    "InvalidPasswordException": InvalidSignUpError,
    "InvalidParameterException": InvalidSignUpError,
}

CONFIRM_ERRORS: ErrorMap = {
    **THROTTLING,
    "CodeMismatchException": InvalidCodeError,
    "ExpiredCodeException": InvalidCodeError,
    # Unknown user or already confirmed: answer like a wrong code, revealing nothing.
    "UserNotFoundException": InvalidCodeError,
    "NotAuthorizedException": InvalidCodeError,
}

LOGIN_ERRORS: ErrorMap = {
    **THROTTLING,
    "NotAuthorizedException": InvalidCredentialsError,
    "UserNotFoundException": InvalidCredentialsError,
    "UserNotConfirmedException": UserNotConfirmedError,
    "PasswordResetRequiredException": UnsupportedChallengeError,
}

REFRESH_ERRORS: ErrorMap = {
    **THROTTLING,
    "NotAuthorizedException": InvalidCredentialsError,
}

# Cognito's own message is shown only where it helps the caller fix the request.
PASS_THROUGH_MESSAGE = (InvalidSignUpError,)


class CognitoIdentityProvider:
    def __init__(
        self,
        *,
        client_id: str,
        user_pool_id: str,
        auto_confirm: bool = False,
        client: "CognitoIdentityProviderClient | None" = None,
    ) -> None:
        if not client_id:
            raise ValueError("Cognito client_id must be set (TRIALRADAR_COGNITO_CLIENT_ID)")
        if auto_confirm and not user_pool_id:
            raise ValueError(
                "Auto-confirm needs the user pool ID (TRIALRADAR_COGNITO_USER_POOL_ID)"
            )
        self._client_id = client_id
        self._user_pool_id = user_pool_id
        self._auto_confirm = auto_confirm
        self._cognito: CognitoIdentityProviderClient = (
            client if client is not None else boto3.client("cognito-idp", config=CLIENT_CONFIG)
        )

    async def sign_up(self, email: str, password: str) -> SignUpResult:
        response = await self._call(
            SIGN_UP_ERRORS,
            self._cognito.sign_up,
            ClientId=self._client_id,
            Username=email,
            Password=password,
            UserAttributes=[{"Name": "email", "Value": email}],
        )
        confirmed = bool(response["UserConfirmed"])
        if self._auto_confirm and not confirmed:
            # Local only. On AWS the API role lacks AdminConfirmSignUp, so a wrong
            # flag fails here (internal error) instead of skipping verification.
            await self._call(
                THROTTLING,
                self._cognito.admin_confirm_sign_up,
                UserPoolId=self._user_pool_id,
                Username=email,
            )
            confirmed = True
        return SignUpResult(user_sub=response["UserSub"], confirmed=confirmed)

    async def confirm(self, email: str, code: str) -> None:
        await self._call(
            CONFIRM_ERRORS,
            self._cognito.confirm_sign_up,
            ClientId=self._client_id,
            Username=email,
            ConfirmationCode=code,
        )

    async def login(self, email: str, password: str) -> TokenSet:
        response = await self._call(
            LOGIN_ERRORS,
            self._cognito.initiate_auth,
            ClientId=self._client_id,
            AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": email, "PASSWORD": password},
        )
        return self._token_set(response)

    async def refresh(self, refresh_token: str) -> TokenSet:
        response = await self._call(
            REFRESH_ERRORS,
            self._cognito.initiate_auth,
            ClientId=self._client_id,
            AuthFlow="REFRESH_TOKEN_AUTH",
            AuthParameters={"REFRESH_TOKEN": refresh_token},
        )
        return self._token_set(response)

    @staticmethod
    def _token_set(response: Mapping[str, Any]) -> TokenSet:
        result = response.get("AuthenticationResult")
        if result is None:
            # e.g. NEW_PASSWORD_REQUIRED or MFA; not part of this API.
            challenge = response.get("ChallengeName", "unknown")
            raise UnsupportedChallengeError(f"Login requires an unsupported step: {challenge}.")
        return TokenSet(
            access_token=result["AccessToken"],
            expires_in=int(result["ExpiresIn"]),
            refresh_token=result.get("RefreshToken"),
            id_token=result.get("IdToken"),
        )

    @staticmethod
    async def _call(errors: ErrorMap, operation: Callable[..., Any], **params: Any) -> Any:
        try:
            return await asyncio.to_thread(operation, **params)
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            error_type = errors.get(code)
            if error_type is None:
                raise
            message = None
            if issubclass(error_type, PASS_THROUGH_MESSAGE):
                message = exc.response.get("Error", {}).get("Message")
            raise error_type(message) from exc
        except (BotoConnectionError, HTTPClientError) as exc:
            # Unreachable or timed out (after retries): an outage, not a bad request.
            raise IdentityUnavailableError() from exc
