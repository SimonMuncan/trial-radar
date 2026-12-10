"""Ports: the interfaces services depend on.

Adapters for each port live next to this module (Bedrock, Ollama, S3 Vectors,
Cognito, ClinicalTrials.gov). Services receive adapters through their
constructors, so tests can pass in fakes.

All I/O is async. boto3 is synchronous, so AWS adapters wrap its calls in
`asyncio.to_thread` to keep the event loop free.
"""

import enum
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Literal, Protocol

from trialradar.domain.versioning import CatalogEntry, TrialSnapshot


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


RunKind = Literal["first_load", "daily", "catalog", "backfill"]


@dataclass(frozen=True, slots=True)
class SyncRun:
    """A sync run as stored: its frozen query and its page checkpoint."""

    id: uuid.UUID
    kind: RunKind
    topic_id: str | None
    status: Literal["running", "succeeded", "failed"]
    query: TrialQuery
    started_at: datetime
    heartbeat_at: datetime
    next_page_seq: int
    page_token: str | None
    total_count: int | None
    fetched: int
    new_versions: int


class KeepRule(enum.Enum):
    """Which fetched trials a page stores."""

    # Every trial (first load of a topic, backfill by NCT ID).
    ALL = "all"
    # Trials already tracked, or mapping to a followed topic (daily run).
    FOLLOWED_OR_TRACKED = "followed_or_tracked"


@dataclass(frozen=True, slots=True)
class FinishedRun:
    run: SyncRun
    # Distinct trials the run fetched (stored or skipped), however often a
    # trial appeared: compare with run.total_count.
    distinct_trials: int


@dataclass(frozen=True, slots=True)
class SavePageResult:
    # False when the run was no longer at this page (duplicate or stale
    # message) or no longer running; nothing was written.
    applied: bool
    stored: int = 0
    new_versions: int = 0
    # Fetched but not stored (KeepRule.FOLLOWED_OR_TRACKED).
    skipped: int = 0
    # Set when this was the last page: the run finished in the same transaction.
    finished: FinishedRun | None = None


@dataclass(frozen=True, slots=True)
class CatalogSwap:
    """What the last catalog page did to topics."""

    # Topics the catalog reported (inserted or updated).
    topics: int
    # Followed topics that dropped to study_count 0: no study maps to them
    # any more (e.g. a descriptor merged or retired in NLM's yearly update).
    followed_now_empty: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class CatalogPageResult:
    # False when the run was not running or not at this page; nothing written.
    applied: bool
    # Studies this run saw for the first time (the ones counted).
    first_seen: int = 0
    # NCT IDs this page added to pending_fetch: untracked trials that map to
    # a followed topic, and tracked trials whose stored topics differ.
    missing: int = 0
    drifted: int = 0
    # Set on the last page: the run finished and its counts went into topics,
    # in the same transaction.
    finished: FinishedRun | None = None
    swap: CatalogSwap | None = None


class SyncAlreadyRunning(Exception):
    """A run of this topic (first load) or global kind is already running."""


class SyncRepository(Protocol):
    """Sync runs, trials and their versions. Every method is one transaction."""

    async def start_run(
        self, kind: RunKind, topic_id: str | None, query: TrialQuery, stale_before: datetime
    ) -> SyncRun:
        """Start a run with its frozen query. A running run of the same topic or
        global kind whose heartbeat is older than `stale_before` is marked failed
        first (a backfill's IDs go back to pending_fetch). Raises
        SyncAlreadyRunning when a live one exists."""
        ...

    async def get_run(self, run_id: uuid.UUID) -> SyncRun | None: ...

    async def save_page(
        self,
        run_id: uuid.UUID,
        page_seq: int,
        snapshots: Sequence[TrialSnapshot],
        *,
        next_page_token: str | None,
        total_count: int | None,
        keep: KeepRule,
    ) -> SavePageResult:
        """Store a page and advance the checkpoint, atomically, if the run is
        running and at `page_seq`; otherwise write nothing. Without a next page
        token this is the last page and the run finishes in the same
        transaction (see finish_run), so a run never sits at a checkpoint whose
        missing token could be mistaken for "start from the first page"."""
        ...

    async def save_catalog_page(
        self,
        run_id: uuid.UUID,
        page_seq: int,
        entries: Sequence[CatalogEntry],
        *,
        next_page_token: str | None,
        total_count: int | None,
    ) -> CatalogPageResult:
        """Count a catalog page into the run's staging and queue the trials to
        (re)fetch, atomically with the checkpoint, if the run is running and at
        `page_seq`. Never writes trials or trial_topics: save_page is their only
        writer. Without a next page token the counts replace those in topics
        and the run finishes, in the same transaction."""
        ...

    async def start_backfill(self, stale_before: datetime, max_ids: int) -> SyncRun | None:
        """Start a backfill run that takes up to `max_ids` NCT IDs (oldest
        first) out of pending_fetch into its frozen query, with total_count set
        to their number. 'missing' IDs tracked by then are dropped, not
        fetched. A stale backfill is taken over first and its IDs go
        back to pending_fetch. None when nothing is pending; raises
        SyncAlreadyRunning when a live backfill exists."""
        ...

    async def last_catalog_started(self) -> datetime | None:
        """Start of the last successful catalog run, or None."""
        ...

    async def restart_run(self, run_id: uuid.UUID, page_seq: int) -> bool:
        """After an invalid page token: the next page is a first page again
        (no token), under the next page_seq. False if not at `page_seq`."""
        ...

    async def finish_run(self, run_id: uuid.UUID) -> FinishedRun | None:
        """Mark a running run succeeded; a first load also sets its topic's
        loaded_at to the run's start. Returns the distinct trials it saw (the
        per-run record is deleted), or None if it was not running."""
        ...

    async def fail_run(self, run_id: uuid.UUID, error: str) -> bool:
        """Mark a running run failed with its error; a backfill's IDs go back to
        pending_fetch in the same transaction. False if not running."""
        ...

    async def daily_watermark(self) -> datetime | None:
        """Start of the last successful daily run, else of the earliest
        successful first load, else None (nothing loaded yet)."""
        ...

    async def followed_topic_ids(self) -> frozenset[str]: ...

    async def topics_to_load(self) -> list[str]:
        """Followed topics never loaded (loaded_at IS NULL) with no running run."""
        ...

    async def claim_stale_runs(self, stale_before: datetime) -> list[SyncRun]:
        """Running runs whose heartbeat is older than `stale_before`, claimed for
        resuming: their heartbeat is set to now in the same statement, so two
        planners never resume the same run and a new start does not take it
        over."""
        ...


@dataclass(frozen=True, slots=True)
class PageTask:
    """One message on the ingest queue: fetch and store page `page_seq` of a run.
    The page token is not in the message: the run's checkpoint holds it."""

    sync_run_id: uuid.UUID
    page_seq: int


class IngestQueue(Protocol):
    """The ingest queue (SQS); its consumer is IngestService.handle_page."""

    async def send_page(self, task: PageTask) -> None: ...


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
