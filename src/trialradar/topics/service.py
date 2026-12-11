"""Topic search, follows, bundles and the trial overview.

A change to follows runs in one repository transaction (TopicRepository), which
starts a first load for every topic gaining its first follower. Page 0 of
those loads is sent here, after the commit. If sending fails the change stands
and the client still gets its answer: the run has no heartbeat, so the next
daily plan resumes it once it counts as stale (logged at ERROR).
"""

import logging
import uuid
from dataclasses import dataclass

from trialradar.clients.ports import (
    BundleUpdate,
    BundleView,
    FollowChange,
    FollowPolicy,
    IngestQueue,
    PageTask,
    TopicNotFound,
    TopicNotLoaded,
    TopicRepository,
    TopicTooBroad,
    TopicView,
    TrialFilter,
    TrialRow,
)

logger = logging.getLogger(__name__)

# The overview's default status filter: trials that are or will be running.
ACTIVE_STATUSES = (
    "ACTIVE_NOT_RECRUITING",
    "ENROLLING_BY_INVITATION",
    "NOT_YET_RECRUITING",
    "RECRUITING",
)


@dataclass(frozen=True, slots=True)
class Overview:
    topic: TopicView
    trials: list[TrialRow]
    # Pass as `after` for the next page; None on the last one.
    next_after: str | None


def not_followable_reason(topic: TopicView, max_studies: int) -> str | None:
    """Why the topic cannot be followed directly, or None."""
    if topic.study_count is not None and topic.study_count > max_studies:
        return str(TopicTooBroad(topic.term, topic.study_count, max_studies))
    return None


class TopicService:
    def __init__(
        self,
        repository: TopicRepository,
        queue: IngestQueue,
        policy: FollowPolicy,
        *,
        search_max_results: int,
    ) -> None:
        self._repo = repository
        self._queue = queue
        self.policy = policy
        self._search_max_results = search_max_results

    # Reading

    async def search(self, user_id: uuid.UUID, query: str) -> list[TopicView]:
        return await self._repo.search(user_id, query.strip(), self._search_max_results)

    async def topic(self, user_id: uuid.UUID, mesh_id: str) -> TopicView:
        topic = await self._repo.get_topic(user_id, mesh_id)
        if topic is None:
            raise TopicNotFound(mesh_id)
        return topic

    async def user_topics(self, user_id: uuid.UUID) -> list[TopicView]:
        return await self._repo.user_topics(user_id)

    async def overview(
        self,
        user_id: uuid.UUID,
        mesh_id: str,
        trial_filter: TrialFilter,
        after: str | None,
        limit: int,
    ) -> Overview:
        """A page of the topic's trials. Only for a topic loaded at least once:
        before that, trials holds only those that came in through other
        topics, and the list would be silently incomplete."""
        topic = await self.topic(user_id, mesh_id)
        if topic.loaded_at is None:
            raise TopicNotLoaded(topic.term, topic.loading)
        rows = await self._repo.trials(mesh_id, trial_filter, after, limit + 1)
        more = len(rows) > limit
        rows = rows[:limit]
        return Overview(topic, rows, rows[-1].nct_id if more else None)

    async def bundles(self, user_id: uuid.UUID, *, include_unpublished: bool) -> list[BundleView]:
        return await self._repo.bundles(user_id, include_unpublished=include_unpublished)

    async def bundle(
        self, user_id: uuid.UUID, slug: str, *, include_unpublished: bool
    ) -> BundleView | None:
        return await self._repo.get_bundle(user_id, slug, include_unpublished=include_unpublished)

    # Following

    async def follow_topic(self, user_id: uuid.UUID, mesh_id: str) -> FollowChange:
        change = await self._repo.follow_topic(user_id, mesh_id, self.policy)
        return await self._started(change, user_id, "Topic followed")

    async def unfollow_topic(self, user_id: uuid.UUID, mesh_id: str) -> FollowChange:
        change = await self._repo.unfollow_topic(user_id, mesh_id, self.policy)
        return await self._started(change, user_id, "Topic unfollowed")

    async def follow_bundle(self, user_id: uuid.UUID, slug: str) -> FollowChange:
        change = await self._repo.follow_bundle(user_id, slug, self.policy)
        return await self._started(change, user_id, "Bundle followed")

    async def unfollow_bundle(self, user_id: uuid.UUID, slug: str) -> FollowChange:
        change = await self._repo.unfollow_bundle(user_id, slug, self.policy)
        return await self._started(change, user_id, "Bundle unfollowed")

    # Bundles (admin)

    async def create_bundle(
        self, admin_id: uuid.UUID, slug: str, name: str, description: str | None
    ) -> BundleView:
        bundle = await self._repo.create_bundle(slug, name, description, admin_id)
        logger.info("Bundle created", extra={"user_id": str(admin_id), "bundle": slug})
        return bundle

    async def update_bundle(
        self, admin_id: uuid.UUID, slug: str, update: BundleUpdate
    ) -> FollowChange:
        change = await self._repo.update_bundle(slug, update, self.policy)
        return await self._started(change, admin_id, "Bundle updated", bundle=slug)

    async def add_bundle_topic(self, admin_id: uuid.UUID, slug: str, mesh_id: str) -> FollowChange:
        change = await self._repo.add_bundle_topic(slug, mesh_id, self.policy)
        return await self._started(change, admin_id, "Bundle topic added", bundle=slug)

    async def remove_bundle_topic(
        self, admin_id: uuid.UUID, slug: str, mesh_id: str
    ) -> FollowChange:
        change = await self._repo.remove_bundle_topic(slug, mesh_id, self.policy)
        return await self._started(change, admin_id, "Bundle topic removed", bundle=slug)

    async def _started(
        self, change: FollowChange, user_id: uuid.UUID, message: str, *, bundle: str | None = None
    ) -> FollowChange:
        """Log the change and send page 0 of every first load it started."""
        fields: dict[str, object] = {"user_id": str(user_id), "changed": change.changed}
        if bundle is not None:
            fields["bundle"] = bundle
        logger.info(message, extra={**fields, "first_loads": len(change.started)})
        for load in change.started:
            run = {"sync_run_id": str(load.sync_run_id), "kind": "first_load"}
            run["topic_id"] = load.mesh_id
            try:
                await self._queue.send_page(PageTask(load.sync_run_id, 0))
            except Exception:
                logger.error(
                    "First load started but its first page could not be sent; "
                    "the next daily plan resumes it once stale",
                    exc_info=True,
                    extra={**run, "user_id": str(user_id)},
                )
            else:
                logger.info("Sync run started", extra={**run, "user_id": str(user_id)})
        return change
