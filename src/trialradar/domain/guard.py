"""The guard on LLM explanations. Pure functions: no I/O.

An explanation is stored only if `check_explanation(text, source)` returns
None, where `source` is the exact input the model was given. Otherwise the
change keeps its template text. Rejected when:

- empty: nothing but whitespace
- too_long: more than `MAX_CHARS` characters
- url: a link or a domain name
- unknown_number: a number that is not in the input

Numbers are compared as values: "1,000" equals "1000", "03" equals "3", and
"7.50" equals "7.5". A date in the input counts with each of its parts
("2027-03-15" makes 2027, 3 and 15 present), and so do the digits of an NCT
ID. A model that computes a number ("dropped by 88") is therefore rejected:
the feed never shows a number the registry did not publish.
"""

import re
from typing import Literal

MAX_CHARS = 400

GuardReason = Literal["empty", "too_long", "url", "unknown_number"]

URL = re.compile(
    r"https?://|\bwww\.|\b[\w-]+\.(?:com|org|gov|net|edu|int|io|info|eu)\b", re.IGNORECASE
)
NUMBER = re.compile(r"\d[\d,]*(?:\.\d+)?")
THOUSANDS = re.compile(r"\d{1,3}(?:,\d{3})+(?:\.\d+)?")


def check_explanation(text: str, source: str) -> GuardReason | None:
    """Why `text` must not be stored as an explanation of `source`, or None."""
    stripped = text.strip()
    if not stripped:
        return "empty"
    if len(stripped) > MAX_CHARS:
        return "too_long"
    if URL.search(stripped):
        return "url"
    if numbers(stripped) - numbers(source):
        return "unknown_number"
    return None


def numbers(text: str) -> set[str]:
    """Every number in `text`, canonical: no thousands separators, no leading
    zeros, no trailing zeros after a decimal point."""
    found: set[str] = set()
    for match in NUMBER.finditer(text):
        token = match.group().rstrip(",")
        if THOUSANDS.fullmatch(token):
            token = token.replace(",", "")
        # Any comma left separates numbers ("1,2"), it does not group digits.
        found.update(_canonical(part) for part in token.split(",") if part)
    return found


def _canonical(number: str) -> str:
    whole, _, fraction = number.partition(".")
    whole = whole.lstrip("0") or "0"
    fraction = fraction.rstrip("0")
    return f"{whole}.{fraction}" if fraction else whole
