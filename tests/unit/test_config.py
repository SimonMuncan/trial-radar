import pytest
from pydantic import ValidationError

from trialradar.config import Settings

ISSUER = "https://cognito-idp.eu-central-1.amazonaws.com/eu-central-1_abc"


def test_jwks_url_defaults_to_issuer_well_known_path() -> None:
    settings = Settings(_env_file=None, cognito_issuer=ISSUER)

    assert settings.jwks_url == f"{ISSUER}/.well-known/jwks.json"


def test_jwks_url_override_wins_over_issuer() -> None:
    override = "http://localhost:4566/eu-central-1_abc/.well-known/jwks.json"
    settings = Settings(_env_file=None, cognito_issuer=ISSUER, cognito_jwks_url=override)

    assert settings.jwks_url == override


def test_auto_confirm_is_off_by_default() -> None:
    assert Settings(_env_file=None).cognito_auto_confirm is False


def test_the_default_first_load_page_limit_covers_the_largest_topic_twice() -> None:
    settings = Settings(_env_file=None)

    assert settings.sync_max_pages_first_load >= 2 * 25


def test_a_first_load_page_limit_below_two_full_passes_is_rejected() -> None:
    with pytest.raises(ValidationError, match="must be at least 50"):
        Settings(_env_file=None, sync_max_pages_first_load=49)


def test_a_smaller_page_size_raises_the_required_first_load_limit() -> None:
    Settings(_env_file=None, ctgov_page_size=500, sync_max_pages_first_load=100)

    with pytest.raises(ValidationError, match="must be at least 100: 50 pages of 500"):
        Settings(_env_file=None, ctgov_page_size=500)
