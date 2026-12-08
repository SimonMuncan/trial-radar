"""Versioning rules for trial snapshots. Pure functions: no I/O, no AWS.

A trial gets a new version only when its normalized content changes. Everything
derived from a trial (summary, embedding) is tied to one version.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class VersionDecision:
    nct_id: str
    new_version: int | None  # None when the content is unchanged
    content_hash: str


def content_hash(normalized: Mapping[str, Any]) -> str:
    """Stable hash of normalized trial content.

    Must not change when key order or volatile fields (fetch timestamps) change.
    """
    raise NotImplementedError


def decide_version(
    nct_id: str,
    normalized: Mapping[str, Any],
    *,
    current_version: int | None,
    current_hash: str | None,
) -> VersionDecision:
    """Return the next version number if the content changed, otherwise None."""
    raise NotImplementedError


def vector_key(nct_id: str, version: int) -> str:
    """Key of a trial version in the vector index, e.g. 'NCT01234567#v3'."""
    raise NotImplementedError
