"""Topic, bundle and run schema against Postgres: the bundle seed, the
followed_topics view, the one-running-run indexes and the updated_at trigger."""

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, date, datetime

import pytest
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from trialradar.bundles.presets import PRESETS, BundlePreset, TopicRef
from trialradar.clients.clinicaltrials import query_params
from trialradar.clients.ports import TrialQuery
from trialradar.db.bundles import seed_bundles
from trialradar.db.migrate import seed
from trialradar.db.models import (
    Bundle,
    BundleTopic,
    SyncRun,
    Topic,
    User,
    UserBundle,
    UserTopic,
    followed_topics,
)

pytestmark = pytest.mark.integration

Factory = async_sessionmaker[AsyncSession]

GOUT = TopicRef("D006073", "Gout")
LUPUS = TopicRef("D008180", "Lupus Erythematosus, Systemic")
ASTHMA = TopicRef("D001249", "Asthma")
PRESET = BundlePreset(
    slug="test-bundle", name="Test bundle", description="For tests.", topics=(GOUT, LUPUS)
)


@pytest.fixture(autouse=True)
async def clean(session_factory: Factory) -> AsyncIterator[None]:
    """Before each test, like the other files: tests run in random order and
    share one database, so no test may rely on another having cleaned up."""
    async with session_factory() as session:
        await session.execute(
            text("TRUNCATE users, topics, bundles, sync_runs, trials, pending_fetch CASCADE")
        )
        await session.commit()
    yield


async def run_seed(factory: Factory, preset: BundlePreset = PRESET) -> int:
    async with factory() as session:
        inserted = await seed_bundles(session, [preset])
        await session.commit()
    return inserted


async def new_user(session: AsyncSession) -> uuid.UUID:
    user_id = await session.scalar(
        insert(User).values(cognito_sub=str(uuid.uuid4())).returning(User.id)
    )
    assert user_id is not None
    return user_id


async def bundle_id(session: AsyncSession, slug: str = PRESET.slug) -> int:
    return (await session.scalars(select(Bundle.id).where(Bundle.slug == slug))).one()


async def followed(session: AsyncSession, user_id: uuid.UUID) -> set[str]:
    rows = await session.scalars(
        select(followed_topics.c.mesh_id).where(followed_topics.c.user_id == user_id)
    )
    return set(rows)


# Seed


async def test_seed_twice_leaves_one_bundle_with_its_topics(session_factory: Factory) -> None:
    assert await run_seed(session_factory) == 1
    assert await run_seed(session_factory) == 0

    async with session_factory() as session:
        bundles = (await session.scalars(select(Bundle))).all()
        topics = {t.mesh_id: t for t in (await session.scalars(select(Topic))).all()}
        links = set(await session.scalars(select(BundleTopic.mesh_id)))

    assert len(bundles) == 1
    assert bundles[0].published is True
    assert bundles[0].created_by is None
    assert links == {GOUT.mesh_id, LUPUS.mesh_id}
    assert topics[GOUT.mesh_id].term == "Gout"
    assert topics[GOUT.mesh_id].study_count is None, "placeholder until the catalog run"
    assert topics[GOUT.mesh_id].loaded_at is None


async def test_seed_does_not_overwrite_an_admin_edit(session_factory: Factory) -> None:
    await run_seed(session_factory)
    async with session_factory() as session:
        bid = await bundle_id(session)
        await session.execute(
            update(Bundle).where(Bundle.id == bid).values(name="Edited", published=False)
        )
        await session.execute(
            BundleTopic.__table__.delete().where(BundleTopic.mesh_id == LUPUS.mesh_id)
        )
        await session.commit()

    changed = BundlePreset(
        slug=PRESET.slug, name="From code", description="x", topics=(GOUT, LUPUS, ASTHMA)
    )
    assert await run_seed(session_factory, changed) == 0

    async with session_factory() as session:
        bundle = (await session.scalars(select(Bundle))).one()
        links = set(await session.scalars(select(BundleTopic.mesh_id)))
    assert bundle.name == "Edited"
    assert bundle.published is False
    assert links == {GOUT.mesh_id}, "a removed topic stays removed, a new one is not added"


async def test_seed_keeps_the_catalog_term_and_count_of_a_topic(session_factory: Factory) -> None:
    async with session_factory() as session:
        await session.execute(
            insert(Topic).values(mesh_id=GOUT.mesh_id, term="Gout (catalog)", study_count=334)
        )
        await session.commit()

    await run_seed(session_factory)

    async with session_factory() as session:
        topic = await session.get(Topic, GOUT.mesh_id)
    assert topic is not None
    assert (topic.term, topic.study_count) == ("Gout (catalog)", 334)


def test_seed_entry_point_inserts_the_shipped_presets_once(database_url: str) -> None:
    assert seed(database_url) == len(PRESETS)
    assert seed(database_url) == 0


# followed_topics view


async def test_view_unions_direct_and_bundle_follows_without_duplicates(
    session_factory: Factory,
) -> None:
    await run_seed(session_factory)
    async with session_factory() as session:
        await session.execute(insert(Topic).values(mesh_id=ASTHMA.mesh_id, term=ASTHMA.term))
        user = await new_user(session)
        other = await new_user(session)
        await session.execute(
            insert(UserTopic).values(
                [
                    {"user_id": user, "mesh_id": ASTHMA.mesh_id},
                    {"user_id": user, "mesh_id": GOUT.mesh_id},  # also in the bundle
                ]
            )
        )
        await session.execute(
            insert(UserBundle).values(user_id=user, bundle_id=await bundle_id(session))
        )
        await session.commit()

        rows = (
            await session.execute(
                select(followed_topics.c.mesh_id, func.count())
                .where(followed_topics.c.user_id == user)
                .group_by(followed_topics.c.mesh_id)
            )
        ).all()
        assert dict(rows) == {ASTHMA.mesh_id: 1, GOUT.mesh_id: 1, LUPUS.mesh_id: 1}
        assert await followed(session, other) == set()


@pytest.mark.parametrize(
    "change",
    [{"published": False}, {"archived_at": datetime(2026, 12, 1, tzinfo=UTC)}],
    ids=["unpublished", "archived"],
)
async def test_view_drops_topics_of_an_unpublished_or_archived_bundle(
    session_factory: Factory, change: dict[str, object]
) -> None:
    await run_seed(session_factory)
    async with session_factory() as session:
        user = await new_user(session)
        bid = await bundle_id(session)
        await session.execute(insert(UserTopic).values(user_id=user, mesh_id=GOUT.mesh_id))
        await session.execute(insert(UserBundle).values(user_id=user, bundle_id=bid))
        await session.commit()
        assert await followed(session, user) == {GOUT.mesh_id, LUPUS.mesh_id}

        await session.execute(update(Bundle).where(Bundle.id == bid).values(**change))
        await session.commit()

        assert await followed(session, user) == {GOUT.mesh_id}, "direct follows remain"


# sync_runs


async def start_run(session: AsyncSession, kind: str, topic_id: str | None) -> None:
    query = TrialQuery(mesh_id=topic_id)
    await session.execute(
        insert(SyncRun).values(kind=kind, topic_id=topic_id, query=query.to_json())
    )


async def test_one_running_first_load_per_topic(session_factory: Factory) -> None:
    await run_seed(session_factory)
    async with session_factory() as session:
        await start_run(session, "first_load", GOUT.mesh_id)
        await start_run(session, "first_load", LUPUS.mesh_id)
        await session.commit()

        with pytest.raises(IntegrityError, match="uq_sync_runs_topic_id_running"):
            await start_run(session, "first_load", GOUT.mesh_id)
        await session.rollback()

        await session.execute(
            update(SyncRun).where(SyncRun.topic_id == GOUT.mesh_id).values(status="failed")
        )
        await start_run(session, "first_load", GOUT.mesh_id)
        await session.commit()


async def test_one_running_global_run_per_kind(session_factory: Factory) -> None:
    async with session_factory() as session:
        await start_run(session, "daily", None)
        await start_run(session, "catalog", None)
        await session.commit()

        with pytest.raises(IntegrityError, match="uq_sync_runs_kind_running_global"):
            await start_run(session, "daily", None)


@pytest.mark.parametrize(
    ("kind", "topic_id"),
    [("first_load", None), ("daily", GOUT.mesh_id), ("catalog", GOUT.mesh_id), ("other", None)],
)
async def test_run_kind_and_topic_must_agree(
    session_factory: Factory, kind: str, topic_id: str | None
) -> None:
    await run_seed(session_factory)
    async with session_factory() as session:
        with pytest.raises(IntegrityError, match="ck_sync_runs_"):
            await start_run(session, kind, topic_id)


async def test_a_run_keeps_its_frozen_query_when_the_watermark_moves(
    session_factory: Factory,
) -> None:
    """Page 2 is built from the stored query, so a run that finishes meanwhile
    and moves the daily watermark (here: a newer successful daily run) cannot
    change it."""
    frozen = TrialQuery(since=date(2026, 12, 8))
    async with session_factory() as session:
        run_id = await session.scalar(
            insert(SyncRun).values(kind="daily", query=frozen.to_json()).returning(SyncRun.id)
        )
        await session.commit()
        page_1 = query_params(TrialQuery.from_json((await session.get(SyncRun, run_id)).query))

        # The watermark moves: a later daily run succeeded (the first run is
        # marked failed to free the one-running-daily index for it).
        await session.execute(update(SyncRun).where(SyncRun.id == run_id).values(status="failed"))
        await session.execute(
            insert(SyncRun).values(
                kind="daily",
                status="succeeded",
                started_at=datetime(2026, 12, 10, tzinfo=UTC),
                query=TrialQuery(since=date(2026, 12, 9)).to_json(),
            )
        )
        await session.execute(update(SyncRun).where(SyncRun.id == run_id).values(status="running"))
        await session.commit()
        session.expunge_all()

        stored = (await session.get(SyncRun, run_id)).query
        page_2 = query_params(TrialQuery.from_json(stored))

    assert stored == frozen.to_json()
    assert page_2 == page_1 == {"query.term": "AREA[LastUpdatePostDate]RANGE[2026-12-08,MAX]"}


# updated_at trigger


async def test_raw_sql_update_moves_updated_at(session_factory: Factory) -> None:
    await run_seed(session_factory)
    async with session_factory() as session:
        before = await session.scalar(select(Bundle.updated_at))
        await session.execute(text("UPDATE bundles SET name = 'Renamed'"))
        await session.commit()
        after = await session.scalar(select(Bundle.updated_at))

    assert before is not None and after is not None
    assert after > before


async def test_an_explicit_updated_at_is_overridden(session_factory: Factory) -> None:
    await run_seed(session_factory)
    past = datetime(2000, 1, 1, tzinfo=UTC)
    async with session_factory() as session:
        await session.execute(update(Topic).values(updated_at=past))
        await session.commit()
        values = set(await session.scalars(select(Topic.updated_at)))

    assert all(value > past for value in values)


async def test_every_table_with_updated_at_has_the_trigger(session_factory: Factory) -> None:
    async with session_factory() as session:
        with_column = set(
            await session.scalars(
                text(
                    "SELECT c.table_name FROM information_schema.columns c "
                    "JOIN information_schema.tables t USING (table_schema, table_name) "
                    "WHERE c.table_schema = 'public' AND c.column_name = 'updated_at' "
                    "AND t.table_type = 'BASE TABLE'"
                )
            )
        )
        with_trigger = set(
            await session.scalars(
                text(
                    "SELECT c.relname FROM pg_trigger t "
                    "JOIN pg_class c ON c.oid = t.tgrelid "
                    "JOIN pg_proc p ON p.oid = t.tgfoid "
                    "WHERE p.proname = 'set_updated_at' AND NOT t.tgisinternal"
                )
            )
        )

    assert with_column == {"topics", "bundles", "trials"}
    assert with_trigger == with_column
