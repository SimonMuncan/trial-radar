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
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Literal, Protocol

from trialradar.domain.follows import FirstLoad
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


def first_load_query(mesh_id: str) -> TrialQuery:
    """A topic's first load: every study tagged with it or a narrower term, all
    statuses. Started by the daily plan and by a topic gaining its first
    follower."""
    return TrialQuery(mesh_id=mesh_id)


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
    # Times the daily plan resumed it as stale.
    resumes: int = 0


@dataclass(frozen=True, slots=True)
class StaleRuns:
    """What the daily plan found stale."""

    # Claimed for resuming from their checkpoint.
    resumed: list[SyncRun]
    # Already resumed the maximum number of times: failed instead.
    failed: list[SyncRun]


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
    # Not stored: quarantined by this page (they failed to store) or before.
    quarantined: int = 0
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
        missing token could be mistaken for "start from the first page".

        Quarantined trials are skipped. If storing the page raises a data or
        integrity error, it is stored trial by trial instead, each in its own
        savepoint: a trial that fails is quarantined as 'data_error' (and
        logged), the rest is stored. Any other error fails the page."""
        ...

    async def fall_back_to_reloads(self, run_id: uuid.UUID, total_count: int | None) -> int | None:
        """A daily run at page 0 whose gap exceeds its page budget: request a
        reload of every followed topic (reload_requested_at) and finish the run
        as succeeded with its fallback flag and the reported total_count,
        fetching nothing, so the watermark moves on. Returns the number of
        topics, or None if the run was not a daily run running at page 0."""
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

    async def fail_run(self, run_id: uuid.UUID, error: str, *, at_page: int | None = None) -> bool:
        """Mark a running run failed with its error, in one transaction with:
        a backfill's IDs going back to pending_fetch with attempts + 1 (those
        reaching the maximum go to quarantined_trials as 'retry_exhausted'); a
        first load's topic counting one more consecutive load failure. With `at_page`, only
        if the run is still at that page. False if nothing was failed."""
        ...

    async def daily_watermark(self) -> datetime | None:
        """Start of the last successful daily run, else of the earliest
        successful first load, else None (nothing loaded yet)."""
        ...

    async def followed_topic_ids(self) -> frozenset[str]: ...

    async def topics_to_load(self) -> list[str]:
        """Followed topics with no running run that were never loaded or had a
        reload requested since their last load. A topic whose consecutive load
        failures reached the maximum is left out until its backoff (1 day x
        2^(failures - maximum), capped) has passed since its last failure."""
        ...

    async def requeue_exhausted_trials(self) -> int:
        """Move trials quarantined as 'retry_exhausted' longer than the maximum
        backoff back to pending_fetch (attempts 0); returns how many."""
        ...

    async def claim_stale_runs(self, stale_before: datetime) -> StaleRuns:
        """Running runs whose heartbeat is older than `stale_before`. Those
        already resumed the maximum number of times are failed (as fail_run);
        the others are claimed for resuming: their heartbeat is set to now and
        their resumes counted in the same statement, so two planners never
        resume the same run and a new start does not take it over."""
        ...


@dataclass(frozen=True, slots=True)
class PageTask:
    """One message on the ingest queue: fetch and store page `page_seq` of a run.
    The page token is not in the message: the run's checkpoint holds it."""

    sync_run_id: uuid.UUID
    page_seq: int


class DetectionQueue(Protocol):
    """Asks for a change detection sweep (a detect_changes message on the
    ingest queue). Sending one too many is harmless: a sweep with nothing to
    do stores nothing."""

    async def request_detection(self) -> None: ...


class IngestQueue(DetectionQueue, Protocol):
    """The ingest queue (SQS); its consumer is the ingest Lambda."""

    async def send_page(self, task: PageTask) -> None: ...


# Change detection and explanations


@dataclass(frozen=True, slots=True)
class VersionTransition:
    """Version `to_version` of a trial and the one before it, without a
    trial_changes row yet. `source_updated_on` is the trial's
    last_update_posted when `to_version` is still its current version."""

    nct_id: str
    to_version: int
    prev_data: dict[str, Any]
    curr_data: dict[str, Any]
    source_updated_on: date | None


@dataclass(frozen=True, slots=True)
class DetectedChange:
    """One trial_changes row to store: the classified transition."""

    nct_id: str
    to_version: int
    source_updated_on: date | None
    rules_version: int
    significant: bool
    change_types: list[str]
    changes: list[dict[str, Any]]
    classify_error: str | None
    template_text: str | None


@dataclass(frozen=True, slots=True)
class StoredChange:
    id: int
    significant: bool


class DetectionBatch(Protocol):
    """Transitions read in one transaction, stored in the same one."""

    @property
    def transitions(self) -> Sequence[VersionTransition]: ...

    async def store(self, changes: Sequence[DetectedChange]) -> list[StoredChange]:
        """Insert the rows; a transition another sweep stored meanwhile is
        skipped (unique on nct_id, to_version). Returns the inserted rows."""
        ...


class ChangeRepository(Protocol):
    def detection_batch(self, limit: int) -> AbstractAsyncContextManager[DetectionBatch]:
        """Up to `limit` versions > 1 without a trial_changes row, oldest NCT ID
        and version first; commits on a clean exit."""
        ...


class ExplainQueue(Protocol):
    """The explain queue (SQS): one {change_id} message per significant change."""

    async def send_explanations(self, change_ids: Sequence[int]) -> None: ...


# Topics, bundles and follows


@dataclass(frozen=True, slots=True)
class FollowPolicy:
    """The rules a change to follows is checked against, under its locks."""

    # Cost guard: a topic above it cannot be followed directly or added to a
    # bundle, and gaining a follower through a bundle does not load it.
    topic_max_studies: int
    # Noise limit on direct follows per user (bundles do not count).
    max_followed_topics: int
    # Churn guard: a topic whose last first load started within this window
    # is not loaded again when it regains a follower.
    reload_after: timedelta


@dataclass(frozen=True, slots=True)
class StartedLoad:
    """A first load started by a change to follows; page 0 is sent after commit."""

    sync_run_id: uuid.UUID
    mesh_id: str


@dataclass(frozen=True, slots=True)
class FollowChange:
    """What a change to follows did to the topics it touched."""

    # Whether a follow row (or a bundle) actually changed; False for a repeat.
    changed: bool
    # Per touched topic, sorted by MeSH ID: whether a first load started, and why not.
    topics: Mapping[str, FirstLoad]
    started: tuple[StartedLoad, ...] = ()


@dataclass(frozen=True, slots=True)
class TopicView:
    """A topic as one user sees it."""

    mesh_id: str
    term: str
    study_count: int | None
    loaded_at: datetime | None
    # A first load is running.
    loading: bool
    # Anyone follows it (directly or through a bundle).
    has_followers: bool
    followed_directly: bool = False
    # Published, non-archived bundles through which this user follows it.
    via_bundles: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class BundleView:
    slug: str
    name: str
    description: str | None
    published: bool
    archived_at: datetime | None
    topics: tuple[TopicView, ...]
    # The calling user follows the bundle.
    following: bool = False


@dataclass(frozen=True, slots=True)
class BundleUpdate:
    """An admin's change to a bundle; None leaves a field as it is."""

    name: str | None = None
    description: str | None = None
    published: bool | None = None
    archived: bool | None = None


@dataclass(frozen=True, slots=True)
class TrialFilter:
    """Trial overview filters; an empty tuple means no filter. Values within
    one filter combine with OR, filters with AND."""

    statuses: tuple[str, ...] = ()
    phases: tuple[str, ...] = ()
    countries: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class TrialRow:
    nct_id: str
    title: str | None
    overall_status: str | None
    phases: tuple[str, ...]
    countries: tuple[str, ...]
    last_update_posted: date | None


class TopicsError(Exception):
    """An expected failure of a topics or follows request; the message is for
    the client."""


class TopicNotFound(TopicsError):
    def __init__(self, mesh_id: str) -> None:
        super().__init__(f"Unknown topic {mesh_id}.")


class BundleNotFound(TopicsError):
    def __init__(self, slug: str) -> None:
        super().__init__(f"Unknown bundle {slug}.")


class BundleExists(TopicsError):
    def __init__(self, slug: str) -> None:
        super().__init__(f"A bundle {slug} already exists.")


class InvalidBundleState(TopicsError):
    """E.g. publishing an archived bundle."""


class TopicTooBroad(TopicsError):
    def __init__(self, term: str, study_count: int, limit: int) -> None:
        super().__init__(
            f"{term} has {study_count:,} studies; the limit is {limit:,}. "
            "Search for a narrower term."
        )


class FollowLimitReached(TopicsError):
    def __init__(self, limit: int) -> None:
        super().__init__(f"You follow {limit} topics, the maximum; unfollow one first.")


class TopicNotLoaded(TopicsError):
    def __init__(self, term: str, loading: bool) -> None:
        state = "its first load is running" if loading else "it has never been loaded"
        super().__init__(f"No trials for {term} yet: {state}.")


class TopicsBusy(TopicsError):
    """The topic rows stayed locked past the lock timeout (e.g. by the weekly
    catalog swap); the request can be retried shortly."""

    def __init__(self) -> None:
        super().__init__("Topics are being updated; retry in a few seconds.")


class TopicRepository(Protocol):
    """Topics, bundles and follows. Every method is one transaction.

    A method that changes follows locks the user (direct follows), the bundle
    and then the touched topics in MeSH ID order, compares their followers
    before and after, and starts first loads (domain.follows) in the same
    transaction. It raises TopicsBusy when a lock is not granted within the
    lock timeout.
    """

    async def search(self, user_id: uuid.UUID, query: str, limit: int) -> list[TopicView]:
        """Topics whose term matches, best match first, then most studies.
        Topics without studies are left out unless the user follows them."""
        ...

    async def get_topic(self, user_id: uuid.UUID, mesh_id: str) -> TopicView | None: ...

    async def user_topics(self, user_id: uuid.UUID) -> list[TopicView]:
        """Every topic the user follows, directly or through a bundle."""
        ...

    async def follow_topic(
        self, user_id: uuid.UUID, mesh_id: str, policy: FollowPolicy
    ) -> FollowChange: ...

    async def unfollow_topic(
        self, user_id: uuid.UUID, mesh_id: str, policy: FollowPolicy
    ) -> FollowChange: ...

    async def bundles(self, user_id: uuid.UUID, *, include_unpublished: bool) -> list[BundleView]:
        """Published, non-archived bundles; every bundle for admins."""
        ...

    async def get_bundle(
        self, user_id: uuid.UUID, slug: str, *, include_unpublished: bool
    ) -> BundleView | None: ...

    async def follow_bundle(
        self, user_id: uuid.UUID, slug: str, policy: FollowPolicy
    ) -> FollowChange: ...

    async def unfollow_bundle(
        self, user_id: uuid.UUID, slug: str, policy: FollowPolicy
    ) -> FollowChange: ...

    async def create_bundle(
        self, slug: str, name: str, description: str | None, created_by: uuid.UUID
    ) -> BundleView: ...

    async def update_bundle(
        self, slug: str, update: BundleUpdate, policy: FollowPolicy
    ) -> FollowChange: ...

    async def add_bundle_topic(
        self, slug: str, mesh_id: str, policy: FollowPolicy
    ) -> FollowChange: ...

    async def remove_bundle_topic(
        self, slug: str, mesh_id: str, policy: FollowPolicy
    ) -> FollowChange: ...

    async def trials(
        self, mesh_id: str, trial_filter: TrialFilter, after: str | None, limit: int
    ) -> list[TrialRow]:
        """Trials mapped to the topic, by NCT ID after `after`."""
        ...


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
