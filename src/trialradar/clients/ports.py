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


class IdentityProvider(Protocol):
    """User sign-up and login (Cognito)."""

    async def sign_up(self, email: str, password: str) -> str:
        """Create a user and return its subject (sub)."""
        ...

    async def confirm(self, email: str, code: str | None = None) -> None:
        """Confirm with an emailed code, or administratively when code is None (local only)."""
        ...

    async def login(self, email: str, password: str) -> TokenSet: ...

    async def refresh(self, refresh_token: str) -> TokenSet: ...
