"""Translate expected service errors into HTTP responses."""

import logging
import math

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from trialradar.clients.ports import (
    BundleExists,
    BundleNotFound,
    FollowLimitReached,
    IdentityError,
    IdentityUnavailableError,
    InvalidBundleState,
    InvalidCodeError,
    InvalidCredentialsError,
    InvalidSignUpError,
    TooManyRequestsError,
    TopicNotFound,
    TopicNotLoaded,
    TopicsBusy,
    TopicsError,
    TopicTooBroad,
    UnsupportedChallengeError,
    UserExistsError,
    UserNotConfirmedError,
)
from trialradar.config import get_settings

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


TOPICS_STATUS: dict[type[TopicsError], int] = {
    TopicNotFound: 404,
    BundleNotFound: 404,
    BundleExists: 409,
    InvalidBundleState: 409,
    TopicNotLoaded: 409,
    TopicTooBroad: 422,
    FollowLimitReached: 422,
    TopicsBusy: 503,
}


async def topics_error_handler(_request: Request, exc: Exception) -> JSONResponse:
    status = next((code for kind, code in TOPICS_STATUS.items() if isinstance(exc, kind)), 500)
    headers = None
    if isinstance(exc, TopicsBusy):
        # Locked topics (the catalog swap): worth retrying after one lock timeout.
        headers = {"Retry-After": str(math.ceil(get_settings().api_lock_timeout_seconds))}
        logger.warning("Topics locked past the lock timeout")
    return JSONResponse(status_code=status, content={"detail": str(exc)}, headers=headers)


def register_error_handlers(app: FastAPI) -> None:
    app.add_exception_handler(IdentityError, identity_error_handler)
    app.add_exception_handler(TopicsError, topics_error_handler)
