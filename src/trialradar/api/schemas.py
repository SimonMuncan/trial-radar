"""Request and response models shared by the topic and bundle routers."""

from datetime import date, datetime
from typing import Annotated, Literal

from fastapi import Path
from pydantic import BaseModel, Field

from trialradar.clients.ports import BundleView, FollowChange, TopicView, TrialRow
from trialradar.domain.follows import FirstLoad
from trialradar.topics.service import not_followable_reason

# A MeSH descriptor ID, e.g. D006073 (6 digits) or D000089183 (9 digits).
MeshId = Annotated[str, Path(pattern=r"^D\d{6}(\d{3})?$", examples=["D006073"])]
SLUG_PATTERN = r"^[a-z0-9]+(-[a-z0-9]+)*$"
Slug = Annotated[str, Path(pattern=SLUG_PATTERN, max_length=64, examples=["rheumatology"])]

LoadState = Literal["not_loaded", "loading", "loaded"]


def load_state(topic: TopicView) -> LoadState:
    if topic.loading:
        return "loading"
    return "loaded" if topic.loaded_at is not None else "not_loaded"


class TopicOut(BaseModel):
    mesh_id: str
    term: str
    # Studies in all statuses (the topic or a narrower term); None before the
    # first catalog run.
    study_count: int | None
    load: LoadState
    loaded_at: datetime | None
    followed_directly: bool
    # Bundles through which you follow this topic.
    via_bundles: list[str]
    followable: bool
    not_followable_reason: str | None = None

    @classmethod
    def of(cls, topic: TopicView, max_studies: int) -> "TopicOut":
        reason = not_followable_reason(topic, max_studies)
        return cls(
            mesh_id=topic.mesh_id,
            term=topic.term,
            study_count=topic.study_count,
            load=load_state(topic),
            loaded_at=topic.loaded_at,
            followed_directly=topic.followed_directly,
            via_bundles=list(topic.via_bundles),
            followable=reason is None,
            not_followable_reason=reason,
        )


class TopicFirstLoad(BaseModel):
    mesh_id: str
    first_load: FirstLoad


class FollowOut(BaseModel):
    """202 when a first load started, 200 otherwise."""

    # False when nothing changed (already following, or not following).
    changed: bool
    # Every touched topic: whether its first load started, and why not.
    topics: list[TopicFirstLoad]

    @classmethod
    def of(cls, change: FollowChange) -> "FollowOut":
        return cls(
            changed=change.changed,
            topics=[TopicFirstLoad(mesh_id=m, first_load=d) for m, d in change.topics.items()],
        )


def follow_status(change: FollowChange) -> int:
    return 202 if change.started else 200


class BundleOut(BaseModel):
    slug: str
    name: str
    description: str | None
    following: bool
    topics: list[TopicOut]

    @classmethod
    def of(cls, bundle: BundleView, max_studies: int) -> "BundleOut":
        return cls(
            slug=bundle.slug,
            name=bundle.name,
            description=bundle.description,
            following=bundle.following,
            topics=[TopicOut.of(t, max_studies) for t in bundle.topics],
        )


class AdminBundleOut(BundleOut):
    published: bool
    archived_at: datetime | None

    @classmethod
    def of(cls, bundle: BundleView, max_studies: int) -> "AdminBundleOut":
        base = BundleOut.of(bundle, max_studies)
        return cls(**base.model_dump(), published=bundle.published, archived_at=bundle.archived_at)


class TrialOut(BaseModel):
    nct_id: str
    title: str | None
    overall_status: str | None
    phases: list[str]
    countries: list[str]
    last_update_posted: date | None

    @classmethod
    def of(cls, row: TrialRow) -> "TrialOut":
        return cls(
            nct_id=row.nct_id,
            title=row.title,
            overall_status=row.overall_status,
            phases=list(row.phases),
            countries=list(row.countries),
            last_update_posted=row.last_update_posted,
        )


class OverviewOut(BaseModel):
    mesh_id: str
    term: str
    # "loading": a new first load is running; the trials are as of loaded_at.
    load: Literal["loaded", "loading"]
    # Start of the last successful first load: "data as of" for a client.
    loaded_at: datetime
    # Anyone follows the topic. Without followers the daily run no longer adds
    # its new trials, so the list may be behind.
    has_followers: bool
    # The status filter applied (the active statuses by default).
    statuses: list[str]
    trials: list[TrialOut]
    # Pass as `after` for the next page; null on the last page.
    next_after: str | None


class BundleCreate(BaseModel):
    slug: str = Field(pattern=SLUG_PATTERN, max_length=64)
    name: str = Field(min_length=1, max_length=200)
    description: str | None = Field(default=None, max_length=2000)


class BundlePatch(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=200)
    description: str | None = Field(default=None, max_length=2000)
    published: bool | None = None
    # true archives (and unpublishes) the bundle; false unarchives it, unpublished.
    archived: bool | None = None


class BundleChangeOut(BaseModel):
    bundle: AdminBundleOut
    follows: FollowOut
