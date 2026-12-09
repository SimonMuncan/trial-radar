"""Ports: the interfaces services depend on.

Adapters for each port live next to this module (Bedrock, Ollama, S3 Vectors,
Cognito, ClinicalTrials.gov). Services receive adapters through their
constructors, so tests can pass in fakes.

All I/O is async. boto3 is synchronous, so AWS adapters wrap its calls in
`asyncio.to_thread` to keep the event loop free.
"""

from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Protocol


@dataclass(frozen=True, slots=True)
class RawTrial:
    """A trial record as returned by the source, before normalization."""

    nct_id: str
    payload: Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class VectorRecord:
    key: str
    embedding: Sequence[float]
    metadata: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class VectorMatch:
    key: str
    distance: float
    metadata: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class SignUpResult:
    user_sub: str
    confirmed: bool


@dataclass(frozen=True, slots=True)
class TokenSet:
    access_token: str
    expires_in: int
    refresh_token: str | None = None
    id_token: str | None = None


class TrialSource(Protocol):
    """Third-party source of clinical trial records (ClinicalTrials.gov)."""

    def fetch_updated_since(self, since: date) -> AsyncIterator[RawTrial]: ...


class Embedder(Protocol):
    """Turns text into vectors. Bedrock Titan on AWS, Ollama locally."""

    @property
    def dimension(self) -> int: ...

    async def embed(self, texts: Sequence[str]) -> list[list[float]]: ...


class LLMProvider(Protocol):
    """Chat model with tool use, shaped after Bedrock Converse."""

    async def converse(
        self,
        messages: Sequence[Mapping[str, Any]],
        *,
        system: str | None = None,
        tools: Sequence[Mapping[str, Any]] | None = None,
        timeout_seconds: float | None = None,
    ) -> Mapping[str, Any]: ...


class VectorStore(Protocol):
    """Vector index for trial summaries (S3 Vectors)."""

    async def put(self, records: Sequence[VectorRecord]) -> None: ...

    async def delete(self, keys: Sequence[str]) -> None: ...

    async def query(
        self,
        embedding: Sequence[float],
        *,
        top_k: int,
        filters: Mapping[str, Any] | None = None,
    ) -> list[VectorMatch]: ...


class IdentityError(Exception):
    """Base for expected identity provider failures. The message is safe to show
    to the API caller; anything else from the provider is an internal error."""

    default_message = "Identity provider error."

    def __init__(self, message: str | None = None) -> None:
        super().__init__(message or self.default_message)


class UserExistsError(IdentityError):
    default_message = "An account with this email already exists."


class InvalidSignUpError(IdentityError):
    default_message = "Sign-up rejected: check the email and password requirements."


class InvalidCodeError(IdentityError):
    default_message = "The confirmation code is invalid or has expired."


class InvalidCredentialsError(IdentityError):
    default_message = "Incorrect email or password."


class UserNotConfirmedError(IdentityError):
    default_message = "The account is not confirmed yet."


class UnsupportedChallengeError(IdentityError):
    default_message = "Login requires a step this API does not support."


class TooManyRequestsError(IdentityError):
    default_message = "Too many requests. Try again later."


class IdentityUnavailableError(IdentityError):
    default_message = "The identity service is unavailable. Try again later."


class IdentityProvider(Protocol):
    """User sign-up and login (Cognito). Raises IdentityError subclasses."""

    async def sign_up(self, email: str, password: str) -> SignUpResult:
        """Create a user. Confirmed at once only when auto-confirm is enabled (local)."""
        ...

    async def confirm(self, email: str, code: str) -> None:
        """Confirm a user with the code sent by email."""
        ...

    async def login(self, email: str, password: str) -> TokenSet: ...

    async def refresh(self, refresh_token: str) -> TokenSet:
        """New access and ID tokens. Cognito does not rotate the refresh token."""
        ...
