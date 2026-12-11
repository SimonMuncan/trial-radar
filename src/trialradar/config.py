"""Application settings, read from environment variables prefixed with TRIALRADAR_.

Locally, `make infra` writes the Cognito settings to .env.local, which is read as a
fallback; real environment variables take precedence. On Lambda the file is absent.

AWS endpoints and credentials are not configured here: boto3 reads AWS_ENDPOINT_URL,
AWS_DEFAULT_REGION and the credential chain itself, so the same code runs locally
against Floci and on AWS.
"""

import math
from functools import lru_cache
from typing import Literal, Self

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="TRIALRADAR_", env_file=".env.local", extra="ignore"
    )

    environment: Literal["local", "dev", "prod"] = "local"

    # Database
    database_url: str = "postgresql+asyncpg://app:app@localhost:5432/app"

    # Cognito
    cognito_user_pool_id: str = ""
    cognito_client_id: str = ""
    cognito_issuer: str = ""
    # Defaults to f"{issuer}/.well-known/jwks.json". Set locally because the Floci
    # issuer host (floci) does not resolve outside the Docker network.
    cognito_jwks_url: str = ""
    # Confirm users at sign-up without an emailed code. Local only: on AWS the API
    # role has no cognito-idp:AdminConfirmSignUp, so a wrong value fails closed.
    cognito_auto_confirm: bool = False
    admin_group: str = "admin"

    # Ingestion
    # Cost guard: a topic whose study_count (all statuses, incl. narrower terms)
    # exceeds it cannot be followed directly.
    topic_max_studies: int = 25_000
    # Noise limit on topics one user follows directly (bundles do not count).
    max_followed_topics: int = Field(default=50, gt=0)
    # Churn guard: a topic that regains its first follower is not loaded again
    # when its last first load started within this many hours; the weekly
    # catalog queues the trials it missed meanwhile.
    refollow_reload_after_hours: float = Field(default=24, ge=0)
    # A catalog run whose total_count exceeds this fails at its first page, so
    # its page limit below stays meaningful (615,411 studies in 2026-12; the
    # registry grows by ~40,000 a year): raise both together.
    catalog_max_studies: int = Field(default=700_000, gt=0)
    # Whether the daily plan starts the weekly catalog run when it is due. Off
    # locally (infra/envs/local.tfvars): every fresh database would otherwise
    # scan all ~616 catalog pages, and a catalog racing the first loads queues
    # their trials as missing. Start one by hand instead.
    catalog_auto_start: bool = True
    # NCT IDs one backfill run takes from pending_fetch; the rest waits for the
    # next one.
    backfill_max_ids: int = Field(default=20_000, gt=0)

    # A running sync run whose heartbeat (last saved page) is older than this is
    # stale: the daily plan resumes it from its checkpoint, and a new start of
    # the same topic or kind takes it over. Rule: it must exceed the ingest
    # queue's visibility timeout x maxReceiveCount (1,080 s x 5 = 5,400 s), the
    # longest SQS keeps retrying one page before the DLQ; otherwise a page that
    # is still being retried would look dead and run twice.
    sync_stale_after_seconds: int = Field(default=7_200, gt=0)

    # A duplicate of a run's last saved page re-sends the next page's message
    # (it may have been lost when the function died between commit and send),
    # but only once the run has been quiet this long: otherwise every ordinary
    # duplicate would double the rest of the chain. Must exceed the worst case
    # of one page (~110 s) and stay below the queue's visibility timeout.
    sync_resend_after_seconds: int = Field(default=300, gt=0)
    # Give-up point for work that keeps failing: a stale run resumed this many
    # times is failed; a topic whose first load failed this many times in a row
    # backs off; an NCT ID in this many failed backfills is quarantined.
    sync_max_attempts: int = Field(default=3, ge=1)
    # Longest wait before ingestion retries on its own: a backed-off topic is
    # loaded again after 1, 2, 4, ... days, at most this; a trial quarantined
    # by failed backfills is queued again after this. Data errors wait for
    # make quarantine-release.
    sync_max_backoff_days: int = Field(default=7, ge=1)
    # Page limits per run kind (a run's restarts count): a runaway chain fails
    # instead of paging forever. A first load holds at most topic_max_studies
    # trials (25 pages of 1,000) and must survive one restart from its last
    # page, so its limit is checked below to be at least twice that; a day has
    # ~1,250 updates.
    sync_max_pages_first_load: int = Field(default=60, gt=0)
    sync_max_pages_daily: int = Field(default=60, gt=0)
    # Checked below: twice the pages of catalog_max_studies (one full restart).
    sync_max_pages_catalog: int = Field(default=1_400, gt=0)
    # Checked below: the batches of backfill_max_ids (a backfill never restarts).
    sync_max_pages_backfill: int = Field(default=50, gt=0)

    # ClinicalTrials.gov API v2 (no key; public rate limit applies)
    ctgov_base_url: str = "https://clinicaltrials.gov/api/v2"
    # Studies per page: the unit of work of one ingest invocation. The API's
    # maximum is 1,000; a full page is ~18 MB of JSON.
    ctgov_page_size: int = Field(default=1_000, ge=1, le=1_000)
    # NCT IDs per filter.ids request (one backfill page). The server rejects
    # URLs from ~8 KB (HTTP 414); with encoded commas an ID costs 14
    # characters, so 400 IDs make ~5.8 KB. The adapter refuses more than 400.
    ctgov_ids_per_request: int = Field(default=400, ge=1, le=400)
    # Per attempt. A full page takes ~2 s; the rest is headroom.
    ctgov_timeout_seconds: float = Field(default=30.0, gt=0)
    # Attempts per page on timeouts, 429 and 5xx, and the total time spent
    # waiting between them. Worst case per page: attempts x timeout + budget,
    # which must stay well below the ingest function timeout.
    ctgov_max_attempts: int = Field(default=3, ge=1)
    ctgov_retry_budget_seconds: float = Field(default=20.0, ge=0)

    # API
    # How long a request waits for locked topic rows (the weekly catalog swap
    # locks all of them) before answering 503 with Retry-After: well below the
    # gateway's 29 s, so the client gets an answer instead of a bare 504.
    api_lock_timeout_seconds: float = Field(default=5.0, gt=0)
    # Topic search: pg_trgm word_similarity threshold for the <% operator, and
    # the most results returned. Measured on the 6,055 catalog topics (2026-12):
    # the extension's default 0.6 misses common typos ("lupis" scores 0.50,
    # "artritis" 0.58); 0.45 finds them with a margin and returns the same as
    # 0.5 for them, while 0.4 and below multiply the matches ("artritis": 78 at
    # 0.4, 406 at 0.3).
    search_similarity_threshold: float = Field(default=0.45, ge=0, le=1)
    search_max_results: int = Field(default=20, gt=0, le=100)

    # Messaging and storage
    # The ingest queue: page chains, the daily plan (EventBridge Scheduler) and
    # manual starts (make plan, make catalog). Set by OpenTofu on the Lambda.
    ingest_queue_url: str = ""
    # The queue's maxReceiveCount (set by OpenTofu from the same value): on a
    # message's last delivery a failing page fails its run before the DLQ.
    ingest_max_receive_count: int = Field(default=5, ge=1)
    # The explain queue: one message per significant trial change. Set by
    # OpenTofu on the ingest Lambda (which sends) and the explain Lambda.
    explain_queue_url: str = ""
    # Change detection: the most version transitions one sweep classifies in
    # one transaction. 500 x <= 8 ms of diff (the longest real eligibility
    # texts) keeps a sweep within a few seconds.
    detect_batch_size: int = Field(default=500, ge=1, le=5000)
    vector_bucket: str = ""
    vector_index: str = "trial-summaries"

    # AI
    llm_model_id: str = "anthropic.claude-3-haiku-20240307-v1:0"
    embedding_backend: Literal["bedrock", "ollama"] = "ollama"
    embedding_model: str = "nomic-embed-text"
    ollama_url: str = "http://localhost:11434"

    # Agent budget (keeps API requests under the 30 s HTTP API limit)
    agent_time_budget_seconds: float = 25.0
    agent_max_tool_calls: int = 4

    @model_validator(mode="after")
    def _runs_fit_their_page_limits(self) -> Self:
        size = self.ctgov_page_size
        # One full restart (an invalid token on the last page) re-reads every
        # page, so paged runs need twice their pages.
        for name, studies, limit in (
            ("first_load", self.topic_max_studies, self.sync_max_pages_first_load),
            ("catalog", self.catalog_max_studies, self.sync_max_pages_catalog),
        ):
            pages = math.ceil(studies / size)
            if limit < 2 * pages:
                raise ValueError(
                    f"sync_max_pages_{name} ({limit}) must be at least {2 * pages}: "
                    f"{pages} pages of {size} for {studies} studies, twice for one restart"
                )
        if self.ctgov_ids_per_request > size:
            raise ValueError(
                f"ctgov_ids_per_request ({self.ctgov_ids_per_request}) must not exceed "
                f"ctgov_page_size ({size}): a batch is fetched as one page"
            )
        batches = math.ceil(self.backfill_max_ids / self.ctgov_ids_per_request)
        if self.sync_max_pages_backfill < batches:
            raise ValueError(
                f"sync_max_pages_backfill ({self.sync_max_pages_backfill}) must be at least "
                f"{batches}: backfill_max_ids ({self.backfill_max_ids}) in batches of "
                f"{self.ctgov_ids_per_request}"
            )
        return self

    @property
    def jwks_url(self) -> str:
        return self.cognito_jwks_url or f"{self.cognito_issuer}/.well-known/jwks.json"


@lru_cache
def get_settings() -> Settings:
    return Settings()
