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
    Settings(
        _env_file=None,
        ctgov_page_size=500,
        sync_max_pages_first_load=100,
        sync_max_pages_catalog=2_800,
    )

    with pytest.raises(ValidationError, match="must be at least 100: 50 pages of 500"):
        Settings(_env_file=None, ctgov_page_size=500, sync_max_pages_catalog=2_800)


def test_the_default_limits_are_valid() -> None:
    settings = Settings(_env_file=None)

    assert settings.sync_max_pages_catalog >= 2 * 700
    assert settings.sync_max_pages_backfill >= 20_000 / 400


def test_a_catalog_page_limit_below_two_full_passes_is_rejected() -> None:
    with pytest.raises(ValidationError, match=r"sync_max_pages_catalog .* at least 1400"):
        Settings(_env_file=None, sync_max_pages_catalog=1_399)


def test_a_larger_catalog_needs_a_larger_page_limit() -> None:
    with pytest.raises(ValidationError, match="at least 1600"):
        Settings(_env_file=None, catalog_max_studies=800_000)


def test_a_backfill_page_limit_must_cover_its_batches() -> None:
    with pytest.raises(ValidationError, match=r"sync_max_pages_backfill .* at least 50"):
        Settings(_env_file=None, sync_max_pages_backfill=49)
    with pytest.raises(ValidationError, match="at least 100"):
        Settings(_env_file=None, ctgov_ids_per_request=200)


def test_an_id_batch_must_fit_in_one_page() -> None:
    with pytest.raises(ValidationError, match="must not exceed ctgov_page_size"):
        Settings(
            _env_file=None,
            ctgov_page_size=300,
            sync_max_pages_first_load=200,
            sync_max_pages_catalog=5_000,
        )


def test_more_than_400_ids_per_request_is_rejected() -> None:
    with pytest.raises(ValidationError):
        Settings(_env_file=None, ctgov_ids_per_request=401)


def test_the_catalog_starts_automatically_by_default() -> None:
    assert Settings(_env_file=None).catalog_auto_start is True


def test_follow_and_search_defaults() -> None:
    settings = Settings()

    assert settings.max_followed_topics == 50
    assert settings.refollow_reload_after_hours == 24
    # Well below the gateway's 29 s.
    assert settings.api_lock_timeout_seconds == 5
    # Below pg_trgm's default 0.6, which misses typos such as "lupis".
    assert settings.search_similarity_threshold == 0.45


@pytest.mark.parametrize(
    "setting",
    [
        {"search_similarity_threshold": 1.1},
        {"search_similarity_threshold": -0.1},
        {"api_lock_timeout_seconds": 0},
        {"max_followed_topics": 0},
        {"search_max_results": 101},
    ],
)
def test_follow_and_search_settings_are_bounded(setting: dict[str, float]) -> None:
    with pytest.raises(ValidationError):
        Settings(**setting)  # type: ignore[arg-type]


def test_ingest_gives_up_after_three_attempts_by_default() -> None:
    settings = Settings()
    assert (settings.sync_max_attempts, settings.sync_max_backoff_days) == (3, 7)
    with pytest.raises(ValidationError):
        Settings(sync_max_attempts=0)
    with pytest.raises(ValidationError):
        Settings(sync_max_backoff_days=0)
