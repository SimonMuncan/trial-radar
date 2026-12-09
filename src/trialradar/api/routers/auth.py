"""Thin /auth endpoints over the IdentityProvider (Cognito).

Sign-up, confirm, login and refresh are public by nature: they are how a caller
obtains a token. GET /auth/me requires one. Emails are trimmed and lowercased
here, so they match however the user types them (Floci ignores the pool's
case-insensitive setting; on AWS this is defense in depth).
"""

import uuid
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, status
from pydantic import AfterValidator, BaseModel, BeforeValidator, EmailStr, Field, SecretStr
from pydantic_core import PydanticCustomError

from trialradar.api.deps import AuthenticatedUser, get_identity_provider
from trialradar.auth.passwords import POOL_PASSWORD_POLICY
from trialradar.clients.ports import IdentityProvider, TokenSet


def _normalize_email(value: Any) -> Any:
    return value.strip().lower() if isinstance(value, str) else value


Email = Annotated[EmailStr, BeforeValidator(_normalize_email)]
# SecretStr keeps passwords out of reprs, logs and tracebacks.
Password = Annotated[SecretStr, Field(min_length=1, max_length=256)]


def _meets_pool_policy(password: SecretStr) -> SecretStr:
    missing = POOL_PASSWORD_POLICY.unmet(password.get_secret_value())
    if missing:
        raise PydanticCustomError(
            "password_policy",
            "Password requirements not met: {missing}.",
            {"missing": ", ".join(missing)},
        )
    return password


# Checked at sign-up only: login must keep working if the policy changes later.
NewPassword = Annotated[
    Password,
    AfterValidator(_meets_pool_policy),
    Field(description="Requirements: " + ", ".join(POOL_PASSWORD_POLICY.requirements()) + "."),
]


class Credentials(BaseModel):
    email: Email
    password: Password


class SignUpRequest(BaseModel):
    email: Email
    password: NewPassword


class ConfirmRequest(BaseModel):
    email: Email
    code: Annotated[str, Field(min_length=1, max_length=64)]


class RefreshRequest(BaseModel):
    # Cognito refresh tokens are about 1.7 KB; the cap bounds the request size.
    refresh_token: Annotated[SecretStr, Field(min_length=1, max_length=4096)]


class SignUpResponse(BaseModel):
    user_sub: str
    confirmed: bool


class TokenResponse(BaseModel):
    access_token: str
    id_token: str | None
    refresh_token: str | None = Field(
        description="Returned on login only; refresh keeps the existing refresh token."
    )
    expires_in: int
    token_type: Literal["Bearer"] = "Bearer"

    @classmethod
    def from_token_set(cls, tokens: TokenSet) -> "TokenResponse":
        return cls(
            access_token=tokens.access_token,
            id_token=tokens.id_token,
            refresh_token=tokens.refresh_token,
            expires_in=tokens.expires_in,
        )


class MeResponse(BaseModel):
    id: uuid.UUID
    sub: str
    groups: list[str]
    is_admin: bool


Identity = Annotated[IdentityProvider, Depends(get_identity_provider)]

router = APIRouter(prefix="/auth", tags=["auth"])


@router.post("/signup", status_code=status.HTTP_201_CREATED)
async def sign_up(body: SignUpRequest, identity: Identity) -> SignUpResponse:
    result = await identity.sign_up(body.email, body.password.get_secret_value())
    return SignUpResponse(user_sub=result.user_sub, confirmed=result.confirmed)


@router.post("/confirm", status_code=status.HTTP_204_NO_CONTENT)
async def confirm(body: ConfirmRequest, identity: Identity) -> None:
    await identity.confirm(body.email, body.code)


@router.post("/login")
async def login(body: Credentials, identity: Identity) -> TokenResponse:
    tokens = await identity.login(body.email, body.password.get_secret_value())
    return TokenResponse.from_token_set(tokens)


@router.post("/refresh")
async def refresh(body: RefreshRequest, identity: Identity) -> TokenResponse:
    tokens = await identity.refresh(body.refresh_token.get_secret_value())
    return TokenResponse.from_token_set(tokens)


@router.get("/me")
async def me(user: AuthenticatedUser) -> MeResponse:
    """The authenticated caller. Creates the user row on the first call."""
    return MeResponse(id=user.id, sub=user.sub, groups=sorted(user.groups), is_admin=user.is_admin)
