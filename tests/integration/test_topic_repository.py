"""SqlTopicRepository against PostgreSQL: follow transitions, locks and the cap."""

import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta

import pytest
from sqlalchemy import func, select, text, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from trialradar.clients.ports import (
    BundleNotFound,
    BundleUpdate,
    FollowLimitReached,
    FollowPolicy,
    InvalidBundleState,
    TopicNotFound,
    TopicsBusy,
    TopicTooBroad,
    TrialFilter,
)
from trialradar.config import Settings
from trialradar.db.models import (
    Bundle,
    BundleTopic,
    SyncRun,
    Topic,
    Trial,
    TrialTopic,
    TrialVersion,
    User,
    UserTopic,
)
from trialradar.db.topics import SqlTopicRepository
from trialradar.domain.follows import FirstLoad

pytestmark = pytest.mark.integration

Factory = async_sessionmaker[AsyncSession]

GOUT, LUPUS, RA, ARTHRITIS = "D006073", "D008180", "D001172", "D001168"
POLICY = FollowPolicy(
    topic_max_studies=25_000, max_followed_topics=3, reload_after=timedelta(hours=24)
)


@pytest.fixture(autouse=True)
async def clean(session_factory: Factory) -> AsyncIterator[None]:
    async with session_factory() as session:
        await session.execute(
            text("TRUNCATE users, topics, bundles, sync_runs, trials, pending_fetch CASCADE")
        )
        await session.commit()
    yield


THRESHOLD = Settings.model_fields["search_similarity_threshold"].default


@pytest.fixture
def repo(session_factory: Factory) -> SqlTopicRepository:
    return SqlTopicRepository(
        session_factory, lock_timeout=timedelta(seconds=5), similarity_threshold=THRESHOLD
    )


async def add_topics(factory: Factory, *topics: tuple[str, str, int | None]) -> None:
    async with factory() as session:
        await session.execute(
            insert(Topic).values(
                [{"mesh_id": m, "term": t, "study_count": n} for m, t, n in topics]
            )
        )
        await session.commit()


async def new_user(factory: Factory) -> uuid.UUID:
    async with factory() as session:
        user_id = await session.scalar(
            insert(User).values(cognito_sub=str(uuid.uuid4())).returning(User.id)
        )
        await session.commit()
    assert user_id is not None
    return user_id


async def add_bundle(
    factory: Factory, slug: str, topics: list[str], *, published: bool = True
) -> None:
    async with factory() as session:
        bundle_id = await session.scalar(
            insert(Bundle)
            .values(slug=slug, name=slug.title(), published=published)
            .returning(Bundle.id)
        )
        if topics:
            await session.execute(
                insert(BundleTopic).values([{"bundle_id": bundle_id, "mesh_id": m} for m in topics])
            )
        await session.commit()


async def first_loads(factory: Factory, mesh_id: str, status: str = "running") -> int:
    async with factory() as session:
        count = await session.scalar(
            select(func.count())
            .select_from(SyncRun)
            .where(SyncRun.topic_id == mesh_id, SyncRun.status == status)
        )
    return count or 0


async def finish_loads(factory: Factory, *, loaded_ago: timedelta) -> None:
    """Every running first load succeeded, `loaded_ago` before now."""
    async with factory() as session:
        loaded = await session.execute(
            update(SyncRun)
            .where(SyncRun.status == "running", SyncRun.kind == "first_load")
            .values(
                status="succeeded",
                finished_at=func.now(),
                started_at=func.now() - loaded_ago,
            )
            .returning(SyncRun.topic_id, SyncRun.started_at)
        )
        for topic_id, started_at in list(loaded):
            await session.execute(
                update(Topic).where(Topic.mesh_id == topic_id).values(loaded_at=started_at)
            )
        await session.commit()


# Following a topic


async def test_the_first_follower_starts_the_first_load(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335))
    user = await new_user(session_factory)

    change = await repo.follow_topic(user, GOUT, POLICY)

    assert change.changed
    assert change.topics == {GOUT: FirstLoad.STARTED}
    ((run_id, mesh_id),) = [(s.sync_run_id, s.mesh_id) for s in change.started]
    assert mesh_id == GOUT
    async with session_factory() as session:
        run = await session.get(SyncRun, run_id)
    assert run is not None
    assert (run.kind, run.status, run.query["mesh_id"]) == ("first_load", "running", GOUT)


async def test_a_second_follower_starts_nothing(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335))
    first, second, third = [await new_user(session_factory) for _ in range(3)]
    await repo.follow_topic(first, GOUT, POLICY)

    while_loading = await repo.follow_topic(second, GOUT, POLICY)
    await finish_loads(session_factory, loaded_ago=timedelta(minutes=5))
    once_loaded = await repo.follow_topic(third, GOUT, POLICY)

    assert (while_loading.topics, while_loading.started) == ({GOUT: FirstLoad.LOADING}, ())
    assert (once_loaded.topics, once_loaded.started) == ({GOUT: FirstLoad.LOADED}, ())
    assert await first_loads(session_factory, GOUT, "succeeded") == 1


async def test_following_twice_changes_nothing(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335))
    user = await new_user(session_factory)
    await repo.follow_topic(user, GOUT, POLICY)

    again = await repo.follow_topic(user, GOUT, POLICY)

    assert not again.changed
    assert again.started == ()
    assert await first_loads(session_factory, GOUT) == 1


async def test_concurrent_first_followers_start_exactly_one_first_load(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335))
    users = [await new_user(session_factory) for _ in range(8)]

    changes = await asyncio.gather(*(repo.follow_topic(u, GOUT, POLICY) for u in users))

    assert sum(len(c.started) for c in changes) == 1
    assert sorted(c.topics[GOUT] for c in changes) == sorted(
        [FirstLoad.STARTED] + [FirstLoad.LOADING] * 7
    )
    assert await first_loads(session_factory, GOUT) == 1


async def test_a_first_load_started_by_the_daily_plan_is_not_started_twice(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335))
    async with session_factory() as session:
        await session.execute(
            insert(SyncRun).values(kind="first_load", topic_id=GOUT, query={"mesh_id": GOUT})
        )
        await session.commit()
    user = await new_user(session_factory)

    change = await repo.follow_topic(user, GOUT, POLICY)

    assert (change.topics, change.started) == ({GOUT: FirstLoad.LOADING}, ())
    assert await first_loads(session_factory, GOUT) == 1


async def test_a_followed_topic_whose_load_failed_is_left_to_the_daily_plan(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335))
    first, second = await new_user(session_factory), await new_user(session_factory)
    await repo.follow_topic(first, GOUT, POLICY)
    async with session_factory() as session:
        await session.execute(update(SyncRun).values(status="failed", finished_at=func.now()))
        await session.commit()

    change = await repo.follow_topic(second, GOUT, POLICY)

    assert (change.topics, change.started) == ({GOUT: FirstLoad.PENDING}, ())


@pytest.mark.parametrize(
    ("loaded_ago", "expected"),
    [
        (timedelta(hours=23), FirstLoad.RECENTLY_LOADED),
        (timedelta(hours=25), FirstLoad.STARTED),
    ],
)
async def test_a_refollow_reloads_only_after_the_churn_window(
    repo: SqlTopicRepository,
    session_factory: Factory,
    loaded_ago: timedelta,
    expected: FirstLoad,
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335))
    user = await new_user(session_factory)
    await repo.follow_topic(user, GOUT, POLICY)
    await finish_loads(session_factory, loaded_ago=loaded_ago)
    unfollowed = await repo.unfollow_topic(user, GOUT, POLICY)

    refollowed = await repo.follow_topic(user, GOUT, POLICY)

    assert unfollowed.topics == {GOUT: FirstLoad.NO_FOLLOWERS}
    assert refollowed.topics == {GOUT: expected}
    assert await first_loads(session_factory, GOUT) == (expected is FirstLoad.STARTED)


async def test_unfollowing_keeps_the_topic_and_its_load(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335))
    user = await new_user(session_factory)
    await repo.follow_topic(user, GOUT, POLICY)
    await finish_loads(session_factory, loaded_ago=timedelta(days=3))

    change = await repo.unfollow_topic(user, GOUT, POLICY)
    again = await repo.unfollow_topic(user, GOUT, POLICY)

    assert change.changed and not again.changed
    topic = await repo.get_topic(user, GOUT)
    assert topic is not None
    assert topic.loaded_at is not None
    assert not topic.has_followers


async def test_a_topic_followed_through_a_bundle_keeps_its_follower(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335))
    await add_bundle(session_factory, "rheumatology", [GOUT])
    user = await new_user(session_factory)
    await repo.follow_bundle(user, "rheumatology", POLICY)
    await repo.follow_topic(user, GOUT, POLICY)

    change = await repo.unfollow_topic(user, GOUT, POLICY)

    assert change.topics == {GOUT: FirstLoad.LOADING}
    topic = await repo.get_topic(user, GOUT)
    assert topic is not None
    assert (topic.followed_directly, topic.via_bundles) == (False, ("rheumatology",))


async def test_a_topic_above_the_cost_limit_cannot_be_followed(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (ARTHRITIS, "Arthritis", 41_200))
    user = await new_user(session_factory)

    with pytest.raises(TopicTooBroad, match=r"Arthritis has 41,200 studies; the limit is 25,000"):
        await repo.follow_topic(user, ARTHRITIS, POLICY)

    assert await repo.user_topics(user) == []
    assert await first_loads(session_factory, ARTHRITIS) == 0


async def test_a_topic_without_a_count_yet_can_be_followed(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    """Seeded topics have no count before the first catalog run; the run's own
    guard at its first page is the backstop."""
    await add_topics(session_factory, (GOUT, "Gout", None))
    user = await new_user(session_factory)

    change = await repo.follow_topic(user, GOUT, POLICY)

    assert change.topics == {GOUT: FirstLoad.STARTED}


async def test_an_unknown_topic_cannot_be_followed(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    user = await new_user(session_factory)

    with pytest.raises(TopicNotFound):
        await repo.follow_topic(user, GOUT, POLICY)
    with pytest.raises(TopicNotFound):
        await repo.unfollow_topic(user, GOUT, POLICY)


# The cap on direct follows


async def test_direct_follows_are_capped_and_bundles_do_not_count(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    ids = [f"D00000{i}" for i in range(5)]
    await add_topics(session_factory, *[(m, f"Topic {m}", 10) for m in ids])
    await add_bundle(session_factory, "bundle", ids[3:])
    user = await new_user(session_factory)
    await repo.follow_bundle(user, "bundle", POLICY)
    for mesh_id in ids[:3]:
        await repo.follow_topic(user, mesh_id, POLICY)

    with pytest.raises(FollowLimitReached, match="You follow 3 topics, the maximum"):
        await repo.follow_topic(user, ids[3], POLICY)
    # Repeating a follow at the cap is not a new follow.
    assert not (await repo.follow_topic(user, ids[0], POLICY)).changed


async def test_parallel_follows_never_exceed_the_cap(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    ids = [f"D00000{i}" for i in range(6)]
    await add_topics(session_factory, *[(m, f"Topic {m}", 10) for m in ids])
    user = await new_user(session_factory)

    results = await asyncio.gather(
        *(repo.follow_topic(user, m, POLICY) for m in ids), return_exceptions=True
    )

    assert sum(not isinstance(r, BaseException) for r in results) == 3
    assert all(isinstance(r, FollowLimitReached) for r in results if isinstance(r, BaseException))
    assert len(await repo.user_topics(user)) == 3


# Bundles


async def test_following_a_bundle_starts_loads_of_its_topics_without_followers(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335), (LUPUS, "Lupus", 2_000))
    await add_bundle(session_factory, "rheumatology", [GOUT, LUPUS])
    someone, user = await new_user(session_factory), await new_user(session_factory)
    await repo.follow_topic(someone, GOUT, POLICY)
    await finish_loads(session_factory, loaded_ago=timedelta(days=2))

    change = await repo.follow_bundle(user, "rheumatology", POLICY)

    assert change.topics == {GOUT: FirstLoad.LOADED, LUPUS: FirstLoad.STARTED}
    assert [s.mesh_id for s in change.started] == [LUPUS]


async def test_a_too_broad_topic_of_a_followed_bundle_is_not_loaded(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    """It was within the limit when an admin added it; a catalog run since
    counted more studies."""
    await add_topics(session_factory, (GOUT, "Gout", 335), (ARTHRITIS, "Arthritis", 41_200))
    await add_bundle(session_factory, "rheumatology", [GOUT, ARTHRITIS])
    user = await new_user(session_factory)

    change = await repo.follow_bundle(user, "rheumatology", POLICY)

    assert change.topics == {ARTHRITIS: FirstLoad.TOO_BROAD, GOUT: FirstLoad.STARTED}


@pytest.mark.parametrize("state", ["unpublished", "archived", "missing"])
async def test_only_published_bundles_can_be_followed(
    repo: SqlTopicRepository, session_factory: Factory, state: str
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335))
    if state != "missing":
        await add_bundle(session_factory, "rheumatology", [GOUT], published=state != "unpublished")
    if state == "archived":
        await repo.update_bundle("rheumatology", BundleUpdate(archived=True), POLICY)
    user = await new_user(session_factory)

    with pytest.raises(BundleNotFound):
        await repo.follow_bundle(user, "rheumatology", POLICY)
    assert await first_loads(session_factory, GOUT) == 0


async def test_adding_a_topic_to_a_followed_bundle_starts_its_first_load(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335), (LUPUS, "Lupus", 2_000))
    await add_bundle(session_factory, "followed", [GOUT])
    await add_bundle(session_factory, "unfollowed", [])
    user = await new_user(session_factory)
    await repo.follow_bundle(user, "followed", POLICY)

    to_unfollowed = await repo.add_bundle_topic("unfollowed", LUPUS, POLICY)
    to_followed = await repo.add_bundle_topic("followed", LUPUS, POLICY)
    again = await repo.add_bundle_topic("followed", LUPUS, POLICY)

    assert (to_unfollowed.topics, to_unfollowed.started) == ({LUPUS: FirstLoad.NO_FOLLOWERS}, ())
    assert to_followed.topics == {LUPUS: FirstLoad.STARTED}
    assert not again.changed
    assert await first_loads(session_factory, LUPUS) == 1


async def test_a_too_broad_topic_cannot_be_added_to_a_bundle(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (ARTHRITIS, "Arthritis", 41_200))
    await add_bundle(session_factory, "rheumatology", [])

    with pytest.raises(TopicTooBroad):
        await repo.add_bundle_topic("rheumatology", ARTHRITIS, POLICY)

    bundle = await repo.get_bundle(uuid.uuid4(), "rheumatology", include_unpublished=True)
    assert bundle is not None
    assert bundle.topics == ()


async def test_archiving_drops_followers_keeps_data_and_republishing_restores_them(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335))
    await add_bundle(session_factory, "rheumatology", [GOUT])
    user = await new_user(session_factory)
    await repo.follow_bundle(user, "rheumatology", POLICY)
    await finish_loads(session_factory, loaded_ago=timedelta(days=2))

    archived = await repo.update_bundle("rheumatology", BundleUpdate(archived=True), POLICY)
    unarchived = await repo.update_bundle("rheumatology", BundleUpdate(archived=False), POLICY)
    published = await repo.update_bundle("rheumatology", BundleUpdate(published=True), POLICY)

    assert archived.topics == {GOUT: FirstLoad.NO_FOLLOWERS}
    # Unarchiving leaves the bundle unpublished: still nobody follows its topics.
    assert unarchived.topics == {GOUT: FirstLoad.NO_FOLLOWERS}
    assert published.topics == {GOUT: FirstLoad.STARTED}
    bundle = await repo.get_bundle(user, "rheumatology", include_unpublished=False)
    assert bundle is not None
    assert bundle.following


async def test_an_archived_bundle_cannot_be_published(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_bundle(session_factory, "rheumatology", [])
    await repo.update_bundle("rheumatology", BundleUpdate(archived=True), POLICY)

    with pytest.raises(InvalidBundleState, match="unarchive it first"):
        await repo.update_bundle("rheumatology", BundleUpdate(published=True), POLICY)
    with pytest.raises(InvalidBundleState):
        await repo.update_bundle(
            "rheumatology", BundleUpdate(archived=True, published=True), POLICY
        )
    # Both at once is fine: unarchive and publish.
    both = await repo.update_bundle(
        "rheumatology", BundleUpdate(archived=False, published=True), POLICY
    )
    assert both.changed


# Locks


@pytest.fixture
def fast_repo(session_factory: Factory) -> SqlTopicRepository:
    return SqlTopicRepository(
        session_factory, lock_timeout=timedelta(milliseconds=300), similarity_threshold=0.5
    )


async def test_a_locked_topic_fails_fast_with_busy(
    fast_repo: SqlTopicRepository, session_factory: Factory
) -> None:
    """The catalog swap holds every topic row; a follow waits at most the lock
    timeout instead of running into the gateway's limit."""
    await add_topics(session_factory, (GOUT, "Gout", 335))
    user = await new_user(session_factory)
    async with session_factory() as holder:
        await holder.execute(
            text(f"SELECT 1 FROM topics WHERE mesh_id = '{GOUT}' FOR NO KEY UPDATE")
        )
        loop = asyncio.get_running_loop()
        started = loop.time()

        with pytest.raises(TopicsBusy):
            await fast_repo.follow_topic(user, GOUT, POLICY)

        assert loop.time() - started < 3
        await holder.rollback()
    assert (await fast_repo.follow_topic(user, GOUT, POLICY)).changed


@pytest.mark.parametrize(
    ("held", "action", "waits"),
    [
        # An admin edit holds the bundle: a follower waits, so the topics it
        # reads stay the bundle's topics until it commits.
        ("FOR NO KEY UPDATE", "follow", True),
        # A follower holds it FOR SHARE: other followers go ahead, an admin
        # edit waits for it.
        ("FOR SHARE", "follow", False),
        ("FOR SHARE", "admin", True),
    ],
)
async def test_bundle_locks_serialize_admin_edits_with_followers(
    fast_repo: SqlTopicRepository,
    session_factory: Factory,
    held: str,
    action: str,
    waits: bool,
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335))
    await add_bundle(session_factory, "rheumatology", [GOUT])
    user = await new_user(session_factory)
    async with session_factory() as holder:
        await holder.execute(text(f"SELECT 1 FROM bundles WHERE slug = 'rheumatology' {held}"))
        if action == "follow":
            attempt = fast_repo.follow_bundle(user, "rheumatology", POLICY)
        else:
            attempt = fast_repo.update_bundle("rheumatology", BundleUpdate(name="R"), POLICY)

        if waits:
            with pytest.raises(TopicsBusy):
                await attempt
        else:
            assert (await attempt).changed
        await holder.rollback()


# Search


TERMS = [
    ("D008180", "Lupus Erythematosus, Systemic", 4_900),
    ("D008181", "Lupus Nephritis", 1_100),
    ("D008179", "Lupus Erythematosus, Cutaneous", 300),
    (RA, "Arthritis, Rheumatoid", 7_800),
    (ARTHRITIS, "Arthritis", 41_200),
    ("D001171", "Arthritis, Juvenile", 900),
    ("D012216", "Rheumatic Diseases", 1_700),
    (GOUT, "Gout", 335),
    ("D003924", "Diabetes Mellitus, Type 2", 24_000),
    ("D000001", "Retired Descriptor Arthritis", 0),
]


async def search(repo: SqlTopicRepository, query: str, user: uuid.UUID | None = None) -> list[str]:
    return [t.term for t in await repo.search(user or uuid.uuid4(), query, 20)]


async def test_search_ranks_by_word_similarity_then_study_count(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, *TERMS)

    # All three contain the word: equal similarity, most studies first.
    assert await search(repo, "lupus") == [
        "Lupus Erythematosus, Systemic",
        "Lupus Nephritis",
        "Lupus Erythematosus, Cutaneous",
    ]
    # Word order does not matter; the exact term comes first.
    assert (await search(repo, "rheumatoid arthritis"))[0] == "Arthritis, Rheumatoid"
    # A prefix matches through the substring match.
    assert await search(repo, "rheumat") == ["Arthritis, Rheumatoid", "Rheumatic Diseases"]


async def test_search_lists_topics_too_broad_to_follow(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, *TERMS)

    found = await repo.search(uuid.uuid4(), "arthritis", 20)

    assert found[0].term == "Arthritis"
    assert found[0].study_count == 41_200


async def test_search_hides_topics_without_studies_unless_followed(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, *TERMS)
    user = await new_user(session_factory)
    hidden = await search(repo, "retired descriptor", user)
    async with session_factory() as session:
        await session.execute(insert(UserTopic).values(user_id=user, mesh_id="D000001"))
        await session.commit()

    assert hidden == []
    assert await search(repo, "retired descriptor", user) == ["Retired Descriptor Arthritis"]
    assert await search(repo, "retired descriptor") == [], "others still don't see it"


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("rheumatiod", "Arthritis, Rheumatoid"),
        ("lupis", "Lupus Erythematosus, Systemic"),
        ("artritis", "Arthritis"),
    ],
)
async def test_search_finds_common_typos(
    repo: SqlTopicRepository, session_factory: Factory, query: str, expected: str
) -> None:
    await add_topics(session_factory, *TERMS)

    assert expected in await search(repo, query)


async def test_the_extension_default_threshold_would_miss_typos(
    session_factory: Factory,
) -> None:
    """Why the threshold is set explicitly: pg_trgm's default is 0.6."""
    await add_topics(session_factory, *TERMS)
    default = SqlTopicRepository(
        session_factory, lock_timeout=timedelta(seconds=5), similarity_threshold=0.6
    )

    assert await search(default, "lupis") == []


@pytest.mark.parametrize("query", ["%", "%%", "_", "__", "\\", "G_ut", "Go%t"])
async def test_search_treats_like_wildcards_literally(
    repo: SqlTopicRepository, session_factory: Factory, query: str
) -> None:
    await add_topics(session_factory, *TERMS)

    assert await search(repo, query) == []


async def test_search_reports_what_the_user_follows(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, *TERMS)
    await add_bundle(session_factory, "rheumatology", [GOUT])
    user = await new_user(session_factory)
    await repo.follow_bundle(user, "rheumatology", POLICY)
    await repo.follow_topic(user, GOUT, POLICY)

    (gout,) = await repo.search(user, "gout", 20)

    assert (gout.followed_directly, gout.via_bundles) == (True, ("rheumatology",))
    assert (gout.loading, gout.has_followers, gout.loaded_at) == (True, True, None)


# Trial overview


async def add_trial(
    factory: Factory,
    nct_id: str,
    status: str,
    phases: list[str],
    countries: list[str],
    *,
    mesh_id: str = GOUT,
) -> None:
    async with factory() as session:
        await session.execute(
            insert(Trial).values(
                nct_id=nct_id,
                current_version=2,
                content_hash="h2",
                hash_version=1,
                overall_status=status,
                phases=phases,
                countries=countries,
            )
        )
        await session.execute(
            insert(TrialVersion).values(
                [
                    {
                        "nct_id": nct_id,
                        "version": version,
                        "content_hash": f"h{version}",
                        "data": {
                            "protocolSection": {
                                "identificationModule": {"briefTitle": f"{nct_id} v{version}"}
                            }
                        },
                    }
                    for version in (1, 2)
                ]
            )
        )
        await session.execute(insert(TrialTopic).values(nct_id=nct_id, mesh_id=mesh_id))
        await session.commit()


async def test_trials_page_by_nct_id_with_the_current_title(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335), (LUPUS, "Lupus", 10))
    for i in range(1, 6):
        await add_trial(session_factory, f"NCT0000000{i}", "RECRUITING", [], [])
    await add_trial(session_factory, "NCT00000009", "RECRUITING", [], [], mesh_id=LUPUS)

    first = await repo.trials(GOUT, TrialFilter(), None, 2)
    rest = await repo.trials(GOUT, TrialFilter(), first[-1].nct_id, 10)

    assert [t.nct_id for t in first + rest] == [f"NCT0000000{i}" for i in range(1, 6)]
    assert first[0].title == "NCT00000001 v2"


async def test_trials_filter_by_status_phase_and_country(
    repo: SqlTopicRepository, session_factory: Factory
) -> None:
    await add_topics(session_factory, (GOUT, "Gout", 335))
    await add_trial(session_factory, "NCT00000001", "RECRUITING", ["PHASE3"], ["Germany"])
    await add_trial(session_factory, "NCT00000002", "COMPLETED", ["PHASE3"], ["Germany"])
    await add_trial(session_factory, "NCT00000003", "RECRUITING", ["PHASE1"], ["France"])
    await add_trial(
        session_factory, "NCT00000004", "NOT_YET_RECRUITING", ["PHASE2", "PHASE3"], ["Spain"]
    )

    async def ids(trial_filter: TrialFilter) -> list[str]:
        return [t.nct_id[-1] for t in await repo.trials(GOUT, trial_filter, None, 10)]

    assert await ids(TrialFilter()) == ["1", "2", "3", "4"]
    assert await ids(TrialFilter(statuses=("RECRUITING", "NOT_YET_RECRUITING"))) == ["1", "3", "4"]
    assert await ids(TrialFilter(phases=("PHASE3",))) == ["1", "2", "4"]
    assert await ids(TrialFilter(countries=("Germany", "Spain"))) == ["1", "2", "4"]
    assert await ids(TrialFilter(statuses=("RECRUITING",), phases=("PHASE3",))) == ["1"]
