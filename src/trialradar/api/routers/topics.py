"""Topics: search, the topics you follow, following and the trial overview."""

from typing import Annotated, Literal

from fastapi import APIRouter, Query, Response

from trialradar.api.deps import AuthenticatedUser, Topics
from trialradar.api.schemas import (
    FollowOut,
    MeshId,
    OverviewOut,
    TopicOut,
    TrialOut,
    follow_status,
)
from trialradar.clients.ports import TrialFilter
from trialradar.topics.service import ACTIVE_STATUSES

router = APIRouter(tags=["topics"])

Status = Literal[
    "all",
    "ACTIVE_NOT_RECRUITING",
    "APPROVED_FOR_MARKETING",
    "AVAILABLE",
    "COMPLETED",
    "ENROLLING_BY_INVITATION",
    "NO_LONGER_AVAILABLE",
    "NOT_YET_RECRUITING",
    "RECRUITING",
    "SUSPENDED",
    "TEMPORARILY_NOT_AVAILABLE",
    "TERMINATED",
    "UNKNOWN",
    "WITHDRAWN",
    "WITHHELD",
]
Phase = Literal["EARLY_PHASE1", "PHASE1", "PHASE2", "PHASE3", "PHASE4", "NA"]


@router.get("/topics")
async def search_topics(
    user: AuthenticatedUser,
    topics: Topics,
    q: Annotated[str, Query(min_length=2, max_length=100, description="Part of a MeSH term.")],
) -> list[TopicOut]:
    """Conditions by MeSH term: best match first, then most studies. Topics too
    broad to follow are listed with followable false and the reason; topics
    without studies only if you follow them."""
    found = await topics.search(user.id, q)
    return [TopicOut.of(t, topics.policy.topic_max_studies) for t in found]


@router.get("/topics/{mesh_id}")
async def get_topic(user: AuthenticatedUser, topics: Topics, mesh_id: MeshId) -> TopicOut:
    return TopicOut.of(await topics.topic(user.id, mesh_id), topics.policy.topic_max_studies)


@router.get("/topics/{mesh_id}/trials")
async def topic_trials(
    user: AuthenticatedUser,
    topics: Topics,
    mesh_id: MeshId,
    status: Annotated[
        list[Status] | None,
        Query(description="Repeatable; default: the active statuses; `all` for every status."),
    ] = None,
    phase: Annotated[list[Phase] | None, Query(description="Repeatable.")] = None,
    country: Annotated[
        list[Annotated[str, Query(min_length=2, max_length=64)]] | None,
        Query(max_length=20, description="Repeatable, e.g. Germany."),
    ] = None,
    after: Annotated[str | None, Query(pattern=r"^NCT\d{8}$")] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
) -> OverviewOut:
    """The topic's trials by NCT ID, one page at a time (pass next_after as
    after). 409 while the topic has never been loaded."""
    if status and "all" in status:
        statuses: tuple[str, ...] = ()
    elif status:
        statuses = tuple(sorted(set(status)))
    else:
        statuses = ACTIVE_STATUSES
    trial_filter = TrialFilter(
        statuses=statuses,
        phases=tuple(sorted(set(phase or ()))),
        countries=tuple(sorted(set(country or ()))),
    )
    overview = await topics.overview(user.id, mesh_id, trial_filter, after, limit)
    topic = overview.topic
    assert topic.loaded_at is not None  # TopicNotLoaded otherwise
    return OverviewOut(
        mesh_id=topic.mesh_id,
        term=topic.term,
        load="loading" if topic.loading else "loaded",
        loaded_at=topic.loaded_at,
        has_followers=topic.has_followers,
        statuses=list(statuses),
        trials=[TrialOut.of(row) for row in overview.trials],
        next_after=overview.next_after,
    )


@router.get("/me/topics")
async def my_topics(user: AuthenticatedUser, topics: Topics) -> list[TopicOut]:
    """Every topic you follow, directly or through a bundle."""
    found = await topics.user_topics(user.id)
    return [TopicOut.of(t, topics.policy.topic_max_studies) for t in found]


@router.put("/me/topics/{mesh_id}", status_code=200, responses={202: {"model": FollowOut}})
async def follow_topic(
    user: AuthenticatedUser, topics: Topics, mesh_id: MeshId, response: Response
) -> FollowOut:
    """Follow a topic. 202 when this starts its first load; 422 when it is too
    broad or you follow the maximum number of topics. Repeating it is harmless."""
    change = await topics.follow_topic(user.id, mesh_id)
    response.status_code = follow_status(change)
    return FollowOut.of(change)


@router.delete("/me/topics/{mesh_id}")
async def unfollow_topic(user: AuthenticatedUser, topics: Topics, mesh_id: MeshId) -> FollowOut:
    """Stop following a topic directly (its data is kept)."""
    return FollowOut.of(await topics.unfollow_topic(user.id, mesh_id))
