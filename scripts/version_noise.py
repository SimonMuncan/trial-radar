"""How many new versions differ from the previous one only in references NLM
added (type DERIVED)? (make version-noise)

Every consecutive pair of stored versions is compared after removing DERIVED
references from both. If a large share of new versions is only that, it is
noise for users, and normalize() should drop them from the hash.

Needs versions beyond the first: run it after some daily runs (make plan).
Reads the development database (TRIALRADAR_DATABASE_URL).
"""

import asyncio

from sqlalchemy import select
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.orm import aliased

from trialradar.config import get_settings
from trialradar.db.models import TrialVersion
from trialradar.domain.versioning import without_derived_references

BATCH = 500


async def measure() -> tuple[int, int]:
    """(new versions compared, of which only DERIVED references changed)."""
    engine = create_async_engine(get_settings().database_url, hide_parameters=True)
    previous = aliased(TrialVersion)
    pairs = noise = 0
    try:
        async with engine.connect() as conn:
            rows = await conn.stream(
                select(previous.data, TrialVersion.data).join(
                    previous,
                    (previous.nct_id == TrialVersion.nct_id)
                    & (previous.version == TrialVersion.version - 1),
                )
            )
            async for before, after in rows:
                pairs += 1
                if without_derived_references(before) == without_derived_references(after):
                    noise += 1
    finally:
        await engine.dispose()
    return pairs, noise


def main() -> None:
    pairs, noise = asyncio.run(measure())
    if not pairs:
        print("No new versions yet (every trial is at version 1): run again after daily runs.")
        return
    print(
        f"{noise} of {pairs} new versions ({100 * noise / pairs:.1f}%) differ only in "
        "DERIVED references"
    )


if __name__ == "__main__":
    main()
