"""Translate expected service errors into HTTP responses."""

import logging

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from trialradar.clients.ports import (
    IdentityError,
    IdentityUnavailableError,
    InvalidCodeError,
    InvalidCredentialsError,
    InvalidSignUpError,
    TooManyRequestsError,
    UnsupportedChallengeError,
    UserExistsError,
    UserNotConfirmedError,
)

logger = logging.getLogger(__name__)

IDENTITY_STATUS: dict[type[IdentityError], int] = {
    UserExistsError: 409,
    InvalidSignUpError: 400,
    InvalidCodeError: 400,
    InvalidCredentialsError: 401,
    UserNotConfirmedError: 403,
    UnsupportedChallengeError: 403,
    TooManyRequestsError: 429,
    IdentityUnavailableError: 503,
}


async def identity_error_handler(_request: Request, exc: Exception) -> JSONResponse:
    status = next((code for kind, code in IDENTITY_STATUS.items() if isinstance(exc, kind)), 500)
    if status >= 500:
        # The client only sees the status; the cause belongs in the log.
        logger.warning("Identity provider error", exc_info=exc)
    return JSONResponse(status_code=status, content={"detail": str(exc)})


def register_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(IdentityError, identity_error_handler)
