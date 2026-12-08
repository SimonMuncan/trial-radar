"""Application settings, read from environment variables prefixed with TRIALRADAR_.

AWS endpoints and credentials are not configured here: boto3 reads AWS_ENDPOINT_URL,
AWS_DEFAULT_REGION and the credential chain itself, so the same code runs locally
against Floci and on AWS.
"""

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="TRIALRADAR_", extra="ignore")

    environment: Literal["local", "dev", "prod"] = "local"

    # Database
    database_url: str = "postgresql+asyncpg://app:app@localhost:5432/app"

    # Cognito
    cognito_user_pool_id: str = ""
    cognito_client_id: str = ""
    cognito_issuer: str = ""  # JWKS URL is derived as f"{issuer}/.well-known/jwks.json"
    admin_group: str = "admin"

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


@lru_cache
def get_settings() -> Settings:
    return Settings()
