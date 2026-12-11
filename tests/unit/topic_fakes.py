"""A fake TopicRepository and IngestQueue for service and router tests."""

import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from trialradar.clients.ports import (
    BundleUpdate,
    BundleView,
    FollowChange,
    FollowPolicy,
    PageTask,
    TopicView,
    TrialFilter,
    TrialRow,
)

LOADED_AT = datetime(2026, 12, 1, 6, 0, tzinfo=UTC)


def topic_view(**changes: Any) -> TopicView:
    values: dict[str, Any] = {
        "mesh_id": "D006073",
        "term": "Gout",
        "study_count": 335,
        "loaded_at": LOADED_AT,
        "loading": False,
        "has_followers": True,
    }
    return TopicView(**{**values, **changes})


def trial_row(nct_id: str) -> TrialRow:
    return TrialRow(
        nct_id=nct_id,
        title=f"Trial {nct_id}",
        overall_status="RECRUITING",
        phases=("PHASE3",),
        countries=("Germany",),
        last_update_posted=None,
    )


def bundle_view(**changes: Any) -> BundleView:
    values: dict[str, Any] = {
        "slug": "rheumatology",
        "name": "Rheumatology",
        "description": None,
        "published": True,
        "archived_at": None,
        "topics": (topic_view(),),
    }
    return BundleView(**{**values, **changes})


@dataclass
class FakeTopicRepository:
    change: FollowChange = field(default_factory=lambda: FollowChange(changed=True, topics={}))
    topic: TopicView | None = field(default_factory=topic_view)
    found: list[TopicView] = field(default_factory=list)
    rows: list[TrialRow] = field(default_factory=list)
    bundle: BundleView | None = field(default_factory=bundle_view)
    error: Exception | None = None
    calls: list[tuple[Any, ...]] = field(default_factory=list)

    def _record(self, *call: Any) -> None:
        self.calls.append(call)
        if self.error is not None:
            raise self.error

    async def search(self, user_id: uuid.UUID, query: str, limit: int) -> list[TopicView]:
        self._record("search", query, limit)
        return self.found

    async def get_topic(self, user_id: uuid.UUID, mesh_id: str) -> TopicView | None:
        self._record("get_topic", mesh_id)
        return self.topic

    async def user_topics(self, user_id: uuid.UUID) -> list[TopicView]:
        self._record("user_topics")
        return self.found

    async def follow_topic(
        self, user_id: uuid.UUID, mesh_id: str, policy: FollowPolicy
    ) -> FollowChange:
        self._record("follow_topic", mesh_id)
        return self.change

    async def unfollow_topic(
        self, user_id: uuid.UUID, mesh_id: str, policy: FollowPolicy
    ) -> FollowChange:
        self._record("unfollow_topic", mesh_id)
        return self.change

    async def bundles(self, user_id: uuid.UUID, *, include_unpublished: bool) -> list[BundleView]:
        self._record("bundles", include_unpublished)
        return [self.bundle] if self.bundle else []

    async def get_bundle(
        self, user_id: uuid.UUID, slug: str, *, include_unpublished: bool
    ) -> BundleView | None:
        self._record("get_bundle", slug, include_unpublished)
        return self.bundle

    async def follow_bundle(
        self, user_id: uuid.UUID, slug: str, policy: FollowPolicy
    ) -> FollowChange:
        self._record("follow_bundle", slug)
        return self.change

    async def unfollow_bundle(
        self, user_id: uuid.UUID, slug: str, policy: FollowPolicy
    ) -> FollowChange:
        self._record("unfollow_bundle", slug)
        return self.change

    async def create_bundle(
        self, slug: str, name: str, description: str | None, created_by: uuid.UUID
    ) -> BundleView:
        self._record("create_bundle", slug, name, description)
        return bundle_view(slug=slug, name=name, published=False, topics=())

    async def update_bundle(
        self, slug: str, update: BundleUpdate, policy: FollowPolicy
    ) -> FollowChange:
        self._record("update_bundle", slug, update)
        return self.change

    async def add_bundle_topic(self, slug: str, mesh_id: str, policy: FollowPolicy) -> FollowChange:
        self._record("add_bundle_topic", slug, mesh_id)
        return self.change

    async def remove_bundle_topic(
        self, slug: str, mesh_id: str, policy: FollowPolicy
    ) -> FollowChange:
        self._record("remove_bundle_topic", slug, mesh_id)
        return self.change

    async def trials(
        self, mesh_id: str, trial_filter: TrialFilter, after: str | None, limit: int
    ) -> list[TrialRow]:
        self._record("trials", mesh_id, trial_filter, after, limit)
        return self.rows[:limit]


@dataclass
class FakeQueue:
    sent: list[PageTask] = field(default_factory=list)
    error: Exception | None = None

    async def send_page(self, task: PageTask) -> None:
        if self.error is not None:
            raise self.error
        self.sent.append(task)
