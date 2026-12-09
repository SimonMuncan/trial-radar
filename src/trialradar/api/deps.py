"""FastAPI dependencies: adapters built from settings, replaceable in tests
through app.dependency_overrides."""

from functools import lru_cache

from trialradar.clients.cognito import CognitoIdentityProvider
from trialradar.clients.ports import IdentityProvider
from trialradar.config import get_settings


@lru_cache
def _cognito() -> CognitoIdentityProvider:
    # One boto3 client per process: creating it is slow, and it is thread-safe.
    settings = get_settings()
    return CognitoIdentityProvider(
        client_id=settings.cognito_client_id,
        user_pool_id=settings.cognito_user_pool_id,
        auto_confirm=settings.cognito_auto_confirm,
    )


def get_identity_provider() -> IdentityProvider:
    return _cognito()
