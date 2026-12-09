import pytest

from trialradar.auth.passwords import POOL_PASSWORD_POLICY, PasswordPolicy

STRICT = PasswordPolicy(
    minimum_length=8,
    require_uppercase=True,
    require_lowercase=True,
    require_numbers=True,
    require_symbols=True,
)


def test_valid_password_meets_every_requirement() -> None:
    assert POOL_PASSWORD_POLICY.unmet("Correct-horse-1") == []


@pytest.mark.parametrize(
    ("password", "missing"),
    [
        ("Short-1a", ["at least 12 characters"]),
        ("correct-horse-1", ["an uppercase letter (A-Z)"]),
        ("CORRECT-HORSE-1", ["a lowercase letter (a-z)"]),
        ("Correct-horse-x", ["a number (0-9)"]),
        (" Correct-horse-1", ["no space at the start or end"]),
        ("Correct-horse-1 ", ["no space at the start or end"]),
        (
            "",
            [
                "at least 12 characters",
                "an uppercase letter (A-Z)",
                "a lowercase letter (a-z)",
                "a number (0-9)",
            ],
        ),
    ],
)
def test_reports_each_missing_requirement(password: str, missing: list[str]) -> None:
    assert POOL_PASSWORD_POLICY.unmet(password) == missing


def test_non_ascii_letters_do_not_count_like_in_cognito() -> None:
    assert POOL_PASSWORD_POLICY.unmet("ÄÖÜcorrecthorse1") == ["an uppercase letter (A-Z)"]


def test_symbols_are_checked_only_when_required() -> None:
    assert STRICT.unmet("Correct1") == ["a symbol such as ! @ # $ %"]
    assert STRICT.unmet("Correct1!") == []
    assert "a symbol such as ! @ # $ %" not in POOL_PASSWORD_POLICY.requirements()


def test_requirements_list_matches_the_pool_policy() -> None:
    assert POOL_PASSWORD_POLICY.requirements() == [
        "at least 12 characters",
        "an uppercase letter (A-Z)",
        "a lowercase letter (a-z)",
        "a number (0-9)",
        "no space at the start or end",
    ]
