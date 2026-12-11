"""The guard on LLM explanations (domain/guard.py)."""

import json

import pytest

from trialradar.domain.guard import MAX_CHARS, check_explanation, numbers

SOURCE = json.dumps(
    {
        "nct_id": "NCT01234567",
        "title": "Colchicine for Acute Gout Flares",
        "changes": [
            {"type": "enrollment_target", "before": {"count": 1200}, "after": {"count": 152}},
            {"type": "timeline", "before": "2027-03-15", "after": "2027-09"},
            {"type": "eligibility", "after": ["HbA1c < 7.5%"]},
        ],
    }
)


@pytest.mark.parametrize(
    "text",
    [
        "The target enrollment fell from 1,200 to 152 participants.",
        "The target enrollment fell from 1200 to 152 participants.",
        "Primary completion moved from 15 March 2027 to September 2027.",
        "Primary completion moved from 03/15/2027 to 09/2027.",
        "Patients now need an HbA1c below 7.50%.",
        "The trial NCT01234567 changed its enrollment.",
        "The trial changed its enrollment.",
    ],
)
def test_accepted(text: str) -> None:
    assert check_explanation(text, SOURCE) is None


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ("", "empty"),
        ("  \n\t ", "empty"),
        ("x" * (MAX_CHARS + 1), "too_long"),
        ("See https://clinicaltrials.gov/study/NCT01234567 for details.", "url"),
        ("See www.example.com.", "url"),
        ("Details are on clinicaltrials.gov.", "url"),
        ("Enrollment dropped by 1,048 participants.", "unknown_number"),
        ("Enrollment dropped by 87%.", "unknown_number"),
        ("Completion moved by 6 months.", "unknown_number"),
        ("HbA1c must now be below 8%.", "unknown_number"),
        ("The trial at 12 sites changed.", "unknown_number"),
    ],
)
def test_rejected(text: str, reason: str) -> None:
    assert check_explanation(text, SOURCE) == reason


def test_the_length_limit_is_inclusive() -> None:
    assert check_explanation("x" * MAX_CHARS, SOURCE) is None
    assert check_explanation(f"  {'x' * MAX_CHARS}  ", SOURCE) is None


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("1,000 and 1000", {"1000"}),
        ("12,345,678", {"12345678"}),
        ("2027-03-15", {"2027", "3", "15"}),
        ("NCT00650767", {"650767"}),
        ("007 and 0", {"7", "0"}),
        ("7.50 and 7.5 and 7.0", {"7.5", "7"}),
        ("doses 1,2 and 3", {"1", "2", "3"}),
        ("March 15, 2027.", {"15", "2027"}),
        ("PHASE2", {"2"}),
        ("no numbers", set()),
    ],
)
def test_numbers_are_canonical(text: str, expected: set[str]) -> None:
    assert numbers(text) == expected
