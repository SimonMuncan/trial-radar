"""Bundle rows: the initial seed from bundles/presets.py."""

from collections.abc import Sequence

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from trialradar.bundles.presets import PRESETS, BundlePreset
from trialradar.db.models import Bundle, BundleTopic, Topic


async def seed_bundles(session: AsyncSession, presets: Sequence[BundlePreset] = PRESETS) -> int:
    """Insert presets whose slug is missing; never touch an existing bundle.

    Idempotent; the caller commits. Returns how many bundles were inserted.

    - Topics are inserted as placeholders (preset term, no count) only when
      missing; the catalog run owns their term and count.
    - A bundle's topics are linked only when this call inserts the bundle, so
      a topic an admin removed from a seeded bundle stays removed.
    - Seeded bundles are published and have no creator. Nobody follows them
      yet, so seeding starts no first load.
    """
    inserted = 0
    for preset in presets:
        await session.execute(
            insert(Topic)
            .values([{"mesh_id": t.mesh_id, "term": t.term} for t in preset.topics])
            .on_conflict_do_nothing(index_elements=[Topic.mesh_id])
        )
        bundle_id = await session.scalar(
            insert(Bundle)
            .values(
                slug=preset.slug,
                name=preset.name,
                description=preset.description,
                published=True,
            )
            .on_conflict_do_nothing(index_elements=[Bundle.slug])
            .returning(Bundle.id)
        )
        if bundle_id is None:
            continue
        await session.execute(
            insert(BundleTopic).values(
                [{"bundle_id": bundle_id, "mesh_id": t.mesh_id} for t in preset.topics]
            )
        )
        inserted += 1
    return inserted
