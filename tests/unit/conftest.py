"""Unit tests run with fixed settings, independent of a developer's .env.local,
and never reach AWS: adapters are built with dummy values and replaced through
dependency overrides where a test exercises them."""

from collections.abc import Iterator

import pytest

from trialradar.api import deps
from trialradar.config import get_settings

UNIT_SETTINGS = {
    "TRIALRADAR_COGNITO_USER_POOL_ID": "eu-central-1_unit",
    "TRIALRADAR_COGNITO_CLIENT_ID": "unit-client-id",
    "TRIALRADAR_COGNITO_ISSUER": "https://cognito-idp.eu-central-1.amazonaws.com/eu-central-1_unit",
    "TRIALRADAR_COGNITO_JWKS_URL": "",
    "TRIALRADAR_COGNITO_AUTO_CONFIRM": "false",
    "TRIALRADAR_INGEST_QUEUE_URL": "https://sqs.invalid/000000000000/unit-ingest",
    "AWS_DEFAULT_REGION": "eu-central-1",
    "AWS_ENDPOINT_URL": "http://aws.invalid",
    # Without keys, boto3 probes the EC2 metadata endpoint (2 s per client).
    "AWS_ACCESS_KEY_ID": "unit",
    "AWS_SECRET_ACCESS_KEY": "unit",
    "AWS_EC2_METADATA_DISABLED": "true",
}


def clear_cached_dependencies() -> None:
    get_settings.cache_clear()
    deps._cognito.cache_clear()
    deps._token_validator.cache_clear()
    deps._topic_service.cache_clear()


@pytest.fixture(autouse=True)
def unit_settings(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    for name, value in UNIT_SETTINGS.items():
        monkeypatch.setenv(name, value)
    clear_cached_dependencies()
    yield
    clear_cached_dependencies()
