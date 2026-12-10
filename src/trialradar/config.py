"""Application settings, read from environment variables prefixed with TRIALRADAR_.

Locally, `make infra` writes the Cognito settings to .env.local, which is read as a
fallback; real environment variables take precedence. On Lambda the file is absent.

AWS endpoints and credentials are not configured here: boto3 reads AWS_ENDPOINT_URL,
AWS_DEFAULT_REGION and the credential chain itself, so the same code runs locally
against Floci and on AWS.
"""

from functools import lru_cache
from typing import Literal

from pydantic import Field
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

    # ClinicalTrials.gov API v2 (no key; public rate limit applies)
    ctgov_base_url: str = "https://clinicaltrials.gov/api/v2"
    # Studies per page: the unit of work of one ingest invocation. The API's
    # maximum is 1,000; a full page is ~18 MB of JSON.
    ctgov_page_size: int = Field(default=1_000, ge=1, le=1_000)
    # Per attempt. A full page takes ~2 s; the rest is headroom.
    ctgov_timeout_seconds: float = Field(default=30.0, gt=0)
    # Attempts per page on timeouts, 429 and 5xx, and the total time spent
    # waiting between them. Worst case per page: attempts x timeout + budget,
    # which must stay well below the ingest function timeout.
    ctgov_max_attempts: int = Field(default=3, ge=1)
    ctgov_retry_budget_seconds: float = Field(default=20.0, ge=0)

    # Messaging and storage
    summary_queue_url: str = ""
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

    @property
    def jwks_url(self) -> str:
        return self.cognito_jwks_url or f"{self.cognito_issuer}/.well-known/jwks.json"


@lru_cache
def get_settings() -> Settings:
    return Settings()
