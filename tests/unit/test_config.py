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
