"""Ports: the interfaces services depend on.

Adapters for each port live next to this module (Bedrock, Ollama, S3 Vectors,
Cognito, ClinicalTrials.gov). Services receive adapters through their
constructors, so tests can pass in fakes.

All I/O is async. boto3 is synchronous, so AWS adapters wrap its calls in
`asyncio.to_thread` to keep the event loop free.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Protocol


@dataclass(frozen=True, slots=True)
class TrialQuery:
    """Which studies a paged fetch returns. Every part is optional; the parts
    combine with AND.

    A run must use the same query for all its pages: the source's page tokens
    are not bound to the query that produced them. The query is therefore
    frozen when the run starts (sync_runs.query, via to_json) and every page is
    built from that stored value, never recomputed.
    """

    # A MeSH topic: studies tagged with it or with a narrower term.
    mesh_id: str | None = None
    # overallStatus values; empty means any status.
    statuses: tuple[str, ...] = ()
    # Studies whose last update was posted on or after this date.
    since: date | None = None
    # Only these NCT IDs (reconciliation batches).
    nct_ids: tuple[str, ...] = ()

    def to_json(self) -> dict[str, Any]:
        """The query as stored on its sync run (every key, always)."""
        return {
            "mesh_id": self.mesh_id,
            "statuses": list(self.statuses),
            "since": self.since.isoformat() if self.since else None,
            "nct_ids": list(self.nct_ids),
        }

    @classmethod
    def from_json(cls, value: Mapping[str, Any]) -> "TrialQuery":
        """The inverse of to_json; rejects anything it would not produce."""
        if set(value) != {"mesh_id", "statuses", "since", "nct_ids"}:
            raise ValueError(f"not a stored TrialQuery: keys {sorted(value)}")
        mesh_id, statuses, since, nct_ids = (
            value["mesh_id"],
            value["statuses"],
            value["since"],
            value["nct_ids"],
        )
        if mesh_id is not None and not isinstance(mesh_id, str):
            raise ValueError("mesh_id must be a string or null")
        if since is not None and not isinstance(since, str):
            raise ValueError("since must be an ISO date or null")
        for name, items in (("statuses", statuses), ("nct_ids", nct_ids)):
            if not isinstance(items, list) or not all(isinstance(i, str) for i in items):
                raise ValueError(f"{name} must be a list of strings")
        return cls(
            mesh_id=mesh_id,
            statuses=tuple(statuses),
            since=date.fromisoformat(since) if since else None,
            nct_ids=tuple(nct_ids),
        )


@dataclass(frozen=True, slots=True)
class TrialPage:
    """One page of studies, as returned by the source (not normalized)."""

    studies: Sequence[Mapping[str, Any]]
    # None on the last page.
    next_page_token: str | None
    # The total number of matching studies; only on the first page.
    total_count: int | None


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


class TrialSourceError(Exception):
    """The source rejected the request (a bug on our side); retrying will not help."""


class InvalidPageToken(TrialSourceError):
    """The page token is malformed or expired; the run restarts from page 0."""


class TrialSourceUnavailable(Exception):
    """Timeouts, rate limiting or server errors outlasted the retries. Transient,
    unlike TrialSourceError: the message is retried later (SQS)."""


class TrialSource(Protocol):
    """Third-party source of clinical trial records (ClinicalTrials.gov).

    A page with `page_token=None` is the first page and carries the total count.
    Raises TrialSourceError (permanent; InvalidPageToken restarts the run) or
    TrialSourceUnavailable (transient).
    """

    async def fetch_page(self, query: TrialQuery, page_token: str | None) -> TrialPage:
        """Full study records (protocolSection, derivedSection, hasResults)."""
        ...

    async def fetch_catalog_page(self, page_token: str | None) -> TrialPage:
        """Every study, with only its NCT ID and condition MeSH terms and
        ancestors: the input of the weekly topic catalog run."""
        ...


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
