"""FastAPI dependencies: adapters built from settings, and the authenticated user.

Adapters are created once per process. Tests replace any of these through
app.dependency_overrides.
"""

import logging
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from functools import lru_cache
from typing import Annotated

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from trialradar.api.access_log import remember_user_id
from trialradar.auth.tokens import (
    InvalidTokenError,
    Principal,
    TokenValidationUnavailableError,
    TokenValidator,
)
from trialradar.clients.cognito import CognitoIdentityProvider
from trialradar.clients.ports import IdentityProvider
from trialradar.config import get_settings
from trialradar.db.session import session_scope
from trialradar.db.users import get_or_create_user

logger = logging.getLogger(__name__)


@lru_cache
def _cognito() -> CognitoIdentityProvider:
    # One boto3 client per process: creating it is slow, and it is thread-safe.
    settings = get_settings()
    return CognitoIdentityProvider(
        client_id=settings.cognito_client_id,
        user_pool_id=settings.cognito_user_pool_id,
        auto_confirm=settings.cognito_auto_confirm,
    )


@lru_cache
def _token_validator() -> TokenValidator:
    # One JWKS cache per process.
    settings = get_settings()
    return TokenValidator.for_cognito(
        issuer=settings.cognito_issuer,
        client_id=settings.cognito_client_id,
        jwks_url=settings.jwks_url,
    )


def init_dependencies() -> None:
    """Build the adapters now, so missing settings stop the app at startup (uvicorn)
    or at Lambda init, instead of failing every request."""
    _cognito()
    _token_validator()


def get_identity_provider() -> IdentityProvider:
    return _cognito()


def get_token_validator() -> TokenValidator:
    return _token_validator()


async def get_session() -> AsyncIterator[AsyncSession]:
    async with session_scope() as session:
        yield session


# auto_error=False: a missing header is answered by current_principal with the
# same 401 shape as an invalid token. The scheme also adds Swagger's Authorize.
bearer_scheme = HTTPBearer(
    auto_error=False,
    description="Cognito access token from POST /auth/login.",
)

UNAUTHORIZED_HEADERS = {"WWW-Authenticate": "Bearer"}


async def current_principal(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer_scheme)],
    validator: Annotated[TokenValidator, Depends(get_token_validator)],
) -> Principal:
    if credentials is None:
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED, "Missing bearer token.", UNAUTHORIZED_HEADERS
        )
    try:
        return await validator.validate(credentials.credentials)
    except InvalidTokenError as exc:
        raise HTTPException(
            status.HTTP_401_UNAUTHORIZED, "Invalid or expired token.", UNAUTHORIZED_HEADERS
        ) from exc
    except TokenValidationUnavailableError as exc:
        logger.warning("Token validation unavailable", exc_info=exc)
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE, "Token validation is unavailable."
        ) from exc


@dataclass(frozen=True, slots=True)
class CurrentUser:
    id: uuid.UUID
    sub: str
    groups: frozenset[str]

    @property
    def is_admin(self) -> bool:
        return get_settings().admin_group in self.groups


async def current_user(
    request: Request,
    principal: Annotated[Principal, Depends(current_principal)],
    session: Annotated[AsyncSession, Depends(get_session)],
) -> CurrentUser:
    """The caller, with a users row created just in time on the first request.

    Committed here, so the row exists even if the endpoint itself fails.
    """
    user = await get_or_create_user(session, principal.sub)
    await session.commit()
    remember_user_id(request.scope, user.id)
    return CurrentUser(id=user.id, sub=principal.sub, groups=principal.groups)


async def require_admin(user: Annotated[CurrentUser, Depends(current_user)]) -> CurrentUser:
    if not user.is_admin:
        raise HTTPException(status.HTTP_403_FORBIDDEN, "Admin group membership required.")
    return user


AuthenticatedUser = Annotated[CurrentUser, Depends(current_user)]
AdminUser = Annotated[CurrentUser, Depends(require_admin)]
