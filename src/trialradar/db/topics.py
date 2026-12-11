"""TopicRepository on PostgreSQL: topic search, bundles, follows and the trial
overview.

A change to follows is one transaction with these rules:

1. `lock_timeout` is set for the transaction (SET LOCAL): a request waits at
   most that long for a lock, then fails with TopicsBusy (HTTP 503) instead of
   running into the gateway's 29 s limit. The weekly catalog swap holds every
   topic row for the length of its last page.
2. Locks are taken in one order: the user row (direct follows, for the cap),
   then the bundle row, then the touched topic rows sorted by MeSH ID. The
   catalog swap locks all topic rows in MeSH ID order too, so no two writers
   wait for each other in a cycle. Rows are locked FOR NO KEY UPDATE: it
   serializes the writers above but lets foreign key checks (a sync run or a
   follow row referring to the topic) through.
3. With the topics locked, which of them have followers is read before and
   after the change; a topic gaining its first follower may start a first load
   (domain.follows) in the same transaction. Two users following the same topic
   at once are serialized by the topic lock: the second sees the first's
   follower and starts nothing.

The first page message of a started load is sent by the service after commit.
"""

import uuid
from collections.abc import AsyncIterator, Iterable, Sequence
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

from sqlalchemy import (
    Interval,
    Select,
    and_,
    delete,
    exists,
    false,
    func,
    insert,
    literal,
    or_,
    select,
    true,
    update,
)
from sqlalchemy.dialects.postgresql import ARRAY, aggregate_order_by
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.types import Text

from trialradar.clients.ports import (
    BundleExists,
    BundleNotFound,
    BundleUpdate,
    BundleView,
    FollowChange,
    FollowLimitReached,
    FollowPolicy,
    InvalidBundleState,
    StartedLoad,
    TopicNotFound,
    TopicsBusy,
    TopicTooBroad,
    TopicView,
    TrialFilter,
    TrialRow,
    first_load_query,
)
from trialradar.db.models import (
    Bundle,
    BundleTopic,
    SyncRun,
    Topic,
    Trial,
    TrialTopic,
    TrialVersion,
    User,
    UserBundle,
    UserTopic,
    followed_topics,
)
from trialradar.domain.follows import FirstLoad, TopicFollowFacts, first_load

# PostgreSQL: lock_not_available, raised when lock_timeout expires.
LOCK_NOT_AVAILABLE = "55P03"
FIRST_LOAD_RUNNING_INDEX = "uq_sync_runs_topic_id_running"


def escape_like(value: str) -> str:
    """`value` as a literal inside a LIKE pattern (escape character: backslash)."""
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _visible(bundle: Any = Bundle) -> Any:
    """Bundles whose followers follow their topics (as in followed_topics)."""
    return and_(bundle.published, bundle.archived_at.is_(None))


def _topic_views(user_id: uuid.UUID) -> Select[Any]:
    """Topics with what one user needs to see about them."""
    via_bundles = (
        select(
            func.coalesce(
                func.array_agg(aggregate_order_by(Bundle.slug, Bundle.slug)),
                literal([], ARRAY(Text)),
            )
        )
        .select_from(BundleTopic)
        .join(Bundle, Bundle.id == BundleTopic.bundle_id)
        .join(UserBundle, UserBundle.bundle_id == Bundle.id)
        .where(BundleTopic.mesh_id == Topic.mesh_id, UserBundle.user_id == user_id, _visible())
        .scalar_subquery()
    )
    return select(
        Topic.mesh_id,
        Topic.term,
        Topic.study_count,
        Topic.loaded_at,
        exists()
        .where(SyncRun.topic_id == Topic.mesh_id, SyncRun.status == "running")
        .label("loading"),
        exists().where(followed_topics.c.mesh_id == Topic.mesh_id).label("has_followers"),
        exists()
        .where(UserTopic.user_id == user_id, UserTopic.mesh_id == Topic.mesh_id)
        .label("followed_directly"),
        via_bundles.label("via_bundles"),
    )


def _to_view(row: Any) -> TopicView:
    return TopicView(
        mesh_id=row.mesh_id,
        term=row.term,
        study_count=row.study_count,
        loaded_at=row.loaded_at,
        loading=row.loading,
        has_followers=row.has_followers,
        followed_directly=row.followed_directly,
        via_bundles=tuple(row.via_bundles),
    )


class SqlTopicRepository:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        lock_timeout: timedelta,
        similarity_threshold: float,
    ) -> None:
        self._sessions = session_factory
        self._lock_timeout_ms = max(1, round(lock_timeout.total_seconds() * 1000))
        self._threshold = similarity_threshold

    # Reading

    async def search(self, user_id: uuid.UUID, query: str, limit: int) -> list[TopicView]:
        followed_by_user = select(followed_topics.c.mesh_id).where(
            followed_topics.c.user_id == user_id
        )
        score = func.word_similarity(query, Topic.term)
        stmt = (
            _topic_views(user_id)
            .where(
                or_(
                    # Indexed (gin_trgm_ops): word_similarity >= the threshold.
                    literal(query).op("<%")(Topic.term),
                    Topic.term.ilike(f"%{escape_like(query)}%", escape="\\"),
                ),
                or_(Topic.study_count.is_distinct_from(0), Topic.mesh_id.in_(followed_by_user)),
            )
            .order_by(
                score.desc(), Topic.study_count.desc().nulls_last(), Topic.term, Topic.mesh_id
            )
            .limit(limit)
        )
        async with self._sessions() as session, session.begin():
            # A custom setting can't be a bind parameter of SET; set_config can.
            await session.execute(
                select(
                    func.set_config("pg_trgm.word_similarity_threshold", str(self._threshold), True)
                )
            )
            return [_to_view(row) for row in await session.execute(stmt)]

    async def get_topic(self, user_id: uuid.UUID, mesh_id: str) -> TopicView | None:
        async with self._sessions() as session:
            row = (
                await session.execute(_topic_views(user_id).where(Topic.mesh_id == mesh_id))
            ).first()
            return _to_view(row) if row else None

    async def user_topics(self, user_id: uuid.UUID) -> list[TopicView]:
        followed = select(followed_topics.c.mesh_id).where(followed_topics.c.user_id == user_id)
        async with self._sessions() as session:
            rows = await session.execute(
                _topic_views(user_id)
                .where(Topic.mesh_id.in_(followed))
                .order_by(Topic.term, Topic.mesh_id)
            )
            return [_to_view(row) for row in rows]

    async def bundles(self, user_id: uuid.UUID, *, include_unpublished: bool) -> list[BundleView]:
        async with self._sessions() as session:
            return await self._bundle_views(
                session, user_id, true() if include_unpublished else _visible()
            )

    async def get_bundle(
        self, user_id: uuid.UUID, slug: str, *, include_unpublished: bool
    ) -> BundleView | None:
        condition = Bundle.slug == slug
        if not include_unpublished:
            condition = and_(condition, _visible())
        async with self._sessions() as session:
            found = await self._bundle_views(session, user_id, condition)
        return found[0] if found else None

    async def trials(
        self, mesh_id: str, trial_filter: TrialFilter, after: str | None, limit: int
    ) -> list[TrialRow]:
        title = TrialVersion.data["protocolSection"]["identificationModule"]["briefTitle"].astext
        stmt = (
            select(
                Trial.nct_id,
                title.label("title"),
                Trial.overall_status,
                Trial.phases,
                Trial.countries,
                Trial.last_update_posted,
            )
            .select_from(TrialTopic)
            .join(Trial, Trial.nct_id == TrialTopic.nct_id)
            .outerjoin(
                TrialVersion,
                and_(
                    TrialVersion.nct_id == Trial.nct_id,
                    TrialVersion.version == Trial.current_version,
                ),
            )
            # Driven by ix_trial_topics_mesh_id_nct_id; at most topic_max_studies
            # rows per topic, so the filters are checked per row.
            .where(TrialTopic.mesh_id == mesh_id)
            .order_by(TrialTopic.nct_id)
            .limit(limit)
        )
        if after is not None:
            stmt = stmt.where(TrialTopic.nct_id > after)
        if trial_filter.statuses:
            stmt = stmt.where(Trial.overall_status.in_(trial_filter.statuses))
        if trial_filter.phases:
            stmt = stmt.where(Trial.phases.overlap(list(trial_filter.phases)))
        if trial_filter.countries:
            stmt = stmt.where(Trial.countries.overlap(list(trial_filter.countries)))
        async with self._sessions() as session:
            return [
                TrialRow(
                    nct_id=row.nct_id,
                    title=row.title,
                    overall_status=row.overall_status,
                    phases=tuple(row.phases),
                    countries=tuple(row.countries),
                    last_update_posted=row.last_update_posted,
                )
                for row in await session.execute(stmt)
            ]

    # Following

    async def follow_topic(
        self, user_id: uuid.UUID, mesh_id: str, policy: FollowPolicy
    ) -> FollowChange:
        async with self._locking() as session:
            await self._lock_user(session, user_id)
            topic = (await self._lock_topics(session, [mesh_id])).get(mesh_id)
            if topic is None:
                raise TopicNotFound(mesh_id)
            before = await self._with_followers(session, [mesh_id])
            following = await session.scalar(
                select(exists().where(UserTopic.user_id == user_id, UserTopic.mesh_id == mesh_id))
            )
            if not following:
                if topic.study_count is not None and topic.study_count > policy.topic_max_studies:
                    raise TopicTooBroad(topic.term, topic.study_count, policy.topic_max_studies)
                count = await session.scalar(
                    select(func.count()).select_from(UserTopic).where(UserTopic.user_id == user_id)
                )
                if (count or 0) >= policy.max_followed_topics:
                    raise FollowLimitReached(policy.max_followed_topics)
                await session.execute(insert(UserTopic).values(user_id=user_id, mesh_id=mesh_id))
            return await self._decide(session, [mesh_id], before, policy, changed=not following)

    async def unfollow_topic(
        self, user_id: uuid.UUID, mesh_id: str, policy: FollowPolicy
    ) -> FollowChange:
        async with self._locking() as session:
            if not await self._lock_topics(session, [mesh_id]):
                raise TopicNotFound(mesh_id)
            before = await self._with_followers(session, [mesh_id])
            deleted = await session.execute(
                delete(UserTopic).where(UserTopic.user_id == user_id, UserTopic.mesh_id == mesh_id)
            )
            changed = deleted.rowcount > 0  # type: ignore[attr-defined]
            return await self._decide(session, [mesh_id], before, policy, changed=changed)

    async def follow_bundle(
        self, user_id: uuid.UUID, slug: str, policy: FollowPolicy
    ) -> FollowChange:
        async with self._locking() as session:
            # FOR SHARE: users following the same bundle don't wait for each
            # other, but an admin's change to it (FOR NO KEY UPDATE) waits, so
            # the topics read here stay the bundle's topics until commit.
            bundle = await self._lock_bundle(session, slug, share=True)
            if bundle is None or not bundle.published or bundle.archived_at is not None:
                raise BundleNotFound(slug)
            mesh_ids = await self._bundle_topic_ids(session, bundle.id)
            await self._lock_topics(session, mesh_ids)
            before = await self._with_followers(session, mesh_ids)
            inserted = await session.scalar(
                pg_insert(UserBundle)
                .values(user_id=user_id, bundle_id=bundle.id)
                .on_conflict_do_nothing()
                .returning(UserBundle.bundle_id)
            )
            return await self._decide(
                session, mesh_ids, before, policy, changed=inserted is not None
            )

    async def unfollow_bundle(
        self, user_id: uuid.UUID, slug: str, policy: FollowPolicy
    ) -> FollowChange:
        async with self._locking() as session:
            # Any bundle, also an archived one: a user can always leave it.
            bundle = await self._lock_bundle(session, slug, share=True)
            if bundle is None:
                raise BundleNotFound(slug)
            mesh_ids = await self._bundle_topic_ids(session, bundle.id)
            await self._lock_topics(session, mesh_ids)
            before = await self._with_followers(session, mesh_ids)
            deleted = await session.execute(
                delete(UserBundle).where(
                    UserBundle.user_id == user_id, UserBundle.bundle_id == bundle.id
                )
            )
            changed = deleted.rowcount > 0  # type: ignore[attr-defined]
            return await self._decide(session, mesh_ids, before, policy, changed=changed)

    # Bundles (admin)

    async def create_bundle(
        self, slug: str, name: str, description: str | None, created_by: uuid.UUID
    ) -> BundleView:
        async with self._sessions() as session, session.begin():
            inserted = await session.scalar(
                pg_insert(Bundle)
                .values(slug=slug, name=name, description=description, created_by=created_by)
                .on_conflict_do_nothing(index_elements=[Bundle.slug])
                .returning(Bundle.id)
            )
            if inserted is None:
                raise BundleExists(slug)
            (view,) = await self._bundle_views(session, created_by, Bundle.id == inserted)
            return view

    async def update_bundle(
        self, slug: str, update_: BundleUpdate, policy: FollowPolicy
    ) -> FollowChange:
        async with self._locking() as session:
            bundle = await self._lock_bundle(session, slug, share=False)
            if bundle is None:
                raise BundleNotFound(slug)
            mesh_ids = await self._bundle_topic_ids(session, bundle.id)
            await self._lock_topics(session, mesh_ids)
            before = await self._with_followers(session, mesh_ids)

            archived = (
                update_.archived if update_.archived is not None else bundle.archived_at is not None
            )
            if update_.published is not None:
                published = update_.published
            else:
                # Archiving unpublishes; unarchiving leaves it unpublished.
                published = False if update_.archived else bundle.published
            if published and archived:
                raise InvalidBundleState(
                    f"Bundle {slug} is archived and cannot be published; unarchive it first."
                )
            values: dict[str, Any] = {"published": published}
            if archived and bundle.archived_at is None:
                values["archived_at"] = func.now()
            elif not archived:
                values["archived_at"] = None
            if update_.name is not None:
                values["name"] = update_.name
            if update_.description is not None:
                values["description"] = update_.description
            changed = (
                published != bundle.published
                or archived != (bundle.archived_at is not None)
                or (update_.name is not None and update_.name != bundle.name)
                or (update_.description is not None and update_.description != bundle.description)
            )
            if changed:
                await session.execute(update(Bundle).where(Bundle.id == bundle.id).values(values))
            return await self._decide(session, mesh_ids, before, policy, changed=changed)

    async def add_bundle_topic(self, slug: str, mesh_id: str, policy: FollowPolicy) -> FollowChange:
        async with self._locking() as session:
            bundle = await self._lock_bundle(session, slug, share=False)
            if bundle is None:
                raise BundleNotFound(slug)
            topic = (await self._lock_topics(session, [mesh_id])).get(mesh_id)
            if topic is None:
                raise TopicNotFound(mesh_id)
            if topic.study_count is not None and topic.study_count > policy.topic_max_studies:
                raise TopicTooBroad(topic.term, topic.study_count, policy.topic_max_studies)
            before = await self._with_followers(session, [mesh_id])
            inserted = await session.scalar(
                pg_insert(BundleTopic)
                .values(bundle_id=bundle.id, mesh_id=mesh_id)
                .on_conflict_do_nothing()
                .returning(BundleTopic.mesh_id)
            )
            return await self._decide(
                session, [mesh_id], before, policy, changed=inserted is not None
            )

    async def remove_bundle_topic(
        self, slug: str, mesh_id: str, policy: FollowPolicy
    ) -> FollowChange:
        async with self._locking() as session:
            bundle = await self._lock_bundle(session, slug, share=False)
            if bundle is None:
                raise BundleNotFound(slug)
            if not await self._lock_topics(session, [mesh_id]):
                raise TopicNotFound(mesh_id)
            before = await self._with_followers(session, [mesh_id])
            deleted = await session.execute(
                delete(BundleTopic).where(
                    BundleTopic.bundle_id == bundle.id, BundleTopic.mesh_id == mesh_id
                )
            )
            changed = deleted.rowcount > 0  # type: ignore[attr-defined]
            return await self._decide(session, [mesh_id], before, policy, changed=changed)

    # Transactions, locks and transitions

    @asynccontextmanager
    async def _locking(self) -> AsyncIterator[AsyncSession]:
        """A transaction that waits at most the lock timeout for any lock."""
        try:
            async with self._sessions() as session, session.begin():
                await session.execute(
                    select(func.set_config("lock_timeout", f"{self._lock_timeout_ms}ms", True))
                )
                yield session
        except DBAPIError as exc:
            if getattr(exc.orig, "sqlstate", None) == LOCK_NOT_AVAILABLE:
                raise TopicsBusy() from exc
            raise

    async def _lock_user(self, session: AsyncSession, user_id: uuid.UUID) -> None:
        await session.execute(
            select(User.id).where(User.id == user_id).with_for_update(key_share=True)
        )

    async def _lock_bundle(self, session: AsyncSession, slug: str, *, share: bool) -> Any:
        return (
            await session.execute(
                select(
                    Bundle.id,
                    Bundle.name,
                    Bundle.description,
                    Bundle.published,
                    Bundle.archived_at,
                )
                .where(Bundle.slug == slug)
                .with_for_update(read=share, key_share=not share)
            )
        ).first()

    async def _lock_topics(self, session: AsyncSession, mesh_ids: Iterable[str]) -> dict[str, Any]:
        ids = sorted(set(mesh_ids))
        if not ids:
            return {}
        rows = await session.execute(
            select(Topic.mesh_id, Topic.term, Topic.study_count)
            .where(Topic.mesh_id.in_(ids))
            .order_by(Topic.mesh_id)
            .with_for_update(key_share=True)
        )
        return {row.mesh_id: row for row in rows}

    async def _bundle_topic_ids(self, session: AsyncSession, bundle_id: int) -> list[str]:
        rows = await session.scalars(
            select(BundleTopic.mesh_id).where(BundleTopic.bundle_id == bundle_id)
        )
        return sorted(rows)

    async def _with_followers(self, session: AsyncSession, mesh_ids: Sequence[str]) -> set[str]:
        if not mesh_ids:
            return set()
        rows = await session.scalars(
            select(followed_topics.c.mesh_id)
            .where(followed_topics.c.mesh_id.in_(mesh_ids))
            .distinct()
        )
        return set(rows)

    async def _decide(
        self,
        session: AsyncSession,
        mesh_ids: Sequence[str],
        before: set[str],
        policy: FollowPolicy,
        *,
        changed: bool,
    ) -> FollowChange:
        """Read the followers after the change and start the first loads due."""
        ids = sorted(set(mesh_ids))
        if not ids:
            return FollowChange(changed=changed, topics={})
        after = await self._with_followers(session, ids)
        running = set(
            await session.scalars(
                select(SyncRun.topic_id).where(
                    SyncRun.status == "running", SyncRun.topic_id.in_(ids)
                )
            )
        )
        recent_since = func.now() - literal(policy.reload_after, Interval())
        rows = await session.execute(
            select(
                Topic.mesh_id,
                Topic.study_count,
                Topic.loaded_at.is_not(None).label("loaded"),
                func.coalesce(Topic.loaded_at > recent_since, false()).label("recent"),
            ).where(Topic.mesh_id.in_(ids))
        )
        decisions: dict[str, FirstLoad] = {}
        started: list[StartedLoad] = []
        for row in sorted(rows, key=lambda r: r.mesh_id):
            decision = first_load(
                TopicFollowFacts(
                    mesh_id=row.mesh_id,
                    had_followers=row.mesh_id in before,
                    has_followers=row.mesh_id in after,
                    loading=row.mesh_id in running,
                    loaded=row.loaded,
                    loaded_recently=row.recent,
                    study_count=row.study_count,
                ),
                max_studies=policy.topic_max_studies,
            )
            if decision is FirstLoad.STARTED:
                run_id = await self._insert_first_load(session, row.mesh_id)
                if run_id is None:
                    decision = FirstLoad.LOADING
                else:
                    started.append(StartedLoad(run_id, row.mesh_id))
            decisions[row.mesh_id] = decision
        return FollowChange(changed=changed, topics=decisions, started=tuple(started))

    async def _insert_first_load(self, session: AsyncSession, mesh_id: str) -> uuid.UUID | None:
        """None when a first load of the topic started meanwhile (the daily plan
        does not lock topics; the unique index decides)."""
        try:
            async with session.begin_nested():
                return await session.scalar(
                    insert(SyncRun)
                    .values(
                        kind="first_load",
                        topic_id=mesh_id,
                        query=first_load_query(mesh_id).to_json(),
                    )
                    .returning(SyncRun.id)
                )
        except IntegrityError as exc:
            if FIRST_LOAD_RUNNING_INDEX in str(exc.orig):
                return None
            raise

    async def _bundle_views(
        self, session: AsyncSession, user_id: uuid.UUID, condition: Any
    ) -> list[BundleView]:
        bundles = (
            await session.execute(
                select(
                    Bundle.id,
                    Bundle.slug,
                    Bundle.name,
                    Bundle.description,
                    Bundle.published,
                    Bundle.archived_at,
                    exists()
                    .where(UserBundle.bundle_id == Bundle.id, UserBundle.user_id == user_id)
                    .label("following"),
                )
                .where(condition)
                .order_by(Bundle.name, Bundle.slug)
            )
        ).all()
        if not bundles:
            return []
        topics: dict[int, list[TopicView]] = {b.id: [] for b in bundles}
        rows = await session.execute(
            _topic_views(user_id)
            .add_columns(BundleTopic.bundle_id)
            .join(BundleTopic, BundleTopic.mesh_id == Topic.mesh_id)
            .where(BundleTopic.bundle_id.in_(list(topics)))
            .order_by(Topic.term, Topic.mesh_id)
        )
        for row in rows:
            topics[row.bundle_id].append(_to_view(row))
        return [
            BundleView(
                slug=b.slug,
                name=b.name,
                description=b.description,
                published=b.published,
                archived_at=b.archived_at,
                topics=tuple(topics[b.id]),
                following=b.following,
            )
            for b in bundles
        ]
