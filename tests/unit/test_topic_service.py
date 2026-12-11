import logging
import uuid
from datetime import timedelta

import pytest

from trialradar.clients.ports import (
    FollowChange,
    FollowPolicy,
    PageTask,
    StartedLoad,
    TopicNotFound,
    TopicNotLoaded,
    TrialFilter,
)
from trialradar.domain.follows import FirstLoad
from trialradar.topics.service import TopicService, not_followable_reason

from .topic_fakes import FakeQueue, FakeTopicRepository, topic_view, trial_row

USER = uuid.UUID("00000000-0000-4000-8000-000000000001")
RUN = uuid.UUID("00000000-0000-4000-8000-0000000000aa")
POLICY = FollowPolicy(
    topic_max_studies=25_000, max_followed_topics=50, reload_after=timedelta(hours=24)
)
STARTED = FollowChange(
    changed=True,
    topics={"D006073": FirstLoad.STARTED},
    started=(StartedLoad(RUN, "D006073"),),
)


@pytest.fixture
def repo() -> FakeTopicRepository:
    return FakeTopicRepository()


@pytest.fixture
def queue() -> FakeQueue:
    return FakeQueue()


@pytest.fixture
def service(repo: FakeTopicRepository, queue: FakeQueue) -> TopicService:
    return TopicService(repo, queue, POLICY, search_max_results=20)


async def test_a_started_first_load_gets_its_first_page_after_the_change(
    service: TopicService, repo: FakeTopicRepository, queue: FakeQueue
) -> None:
    repo.change = STARTED

    change = await service.follow_topic(USER, "D006073")

    assert change is STARTED
    assert queue.sent == [PageTask(RUN, 0)]


async def test_a_failed_send_keeps_the_change_and_logs_an_error(
    service: TopicService,
    repo: FakeTopicRepository,
    queue: FakeQueue,
    caplog: pytest.LogCaptureFixture,
) -> None:
    repo.change = STARTED
    queue.error = RuntimeError("SQS down")

    with caplog.at_level(logging.INFO):
        change = await service.follow_bundle(USER, "rheumatology")

    assert change is STARTED
    (record,) = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert "next daily plan resumes it" in record.getMessage()
    assert record.exc_info is not None
    assert (record.sync_run_id, record.topic_id) == (str(RUN), "D006073")  # type: ignore[attr-defined]
    assert record.user_id == str(USER)  # type: ignore[attr-defined]


async def test_a_change_without_started_loads_sends_nothing(
    service: TopicService, repo: FakeTopicRepository, queue: FakeQueue
) -> None:
    repo.change = FollowChange(changed=True, topics={"D006073": FirstLoad.LOADED})

    await service.unfollow_topic(USER, "D006073")
    await service.add_bundle_topic(USER, "rheumatology", "D006073")

    assert queue.sent == []


async def test_search_trims_the_query_and_caps_the_results(
    service: TopicService, repo: FakeTopicRepository
) -> None:
    await service.search(USER, "  gout ")

    assert repo.calls == [("search", "gout", 20)]


async def test_an_unknown_topic_is_not_found(
    service: TopicService, repo: FakeTopicRepository
) -> None:
    repo.topic = None

    with pytest.raises(TopicNotFound):
        await service.topic(USER, "D006073")


@pytest.mark.parametrize(("loading", "state"), [(False, "never been loaded"), (True, "running")])
async def test_the_overview_needs_a_loaded_topic(
    service: TopicService, repo: FakeTopicRepository, loading: bool, state: str
) -> None:
    repo.topic = topic_view(loaded_at=None, loading=loading)

    with pytest.raises(TopicNotLoaded, match=state):
        await service.overview(USER, "D006073", TrialFilter(), None, 10)

    assert [c[0] for c in repo.calls] == ["get_topic"]


async def test_the_overview_pages_by_nct_id(
    service: TopicService, repo: FakeTopicRepository
) -> None:
    repo.rows = [trial_row(f"NCT0000000{i}") for i in range(1, 4)]

    full = await service.overview(USER, "D006073", TrialFilter(), None, 2)
    last = await service.overview(USER, "D006073", TrialFilter(), "NCT00000002", 3)

    assert ([r.nct_id for r in full.trials], full.next_after) == (
        ["NCT00000001", "NCT00000002"],
        "NCT00000002",
    )
    assert last.next_after is None
    # One more row than the page, to know whether there is a next page.
    assert repo.calls[1][-1] == 3


def test_a_topic_above_the_limit_is_not_followable() -> None:
    assert not_followable_reason(topic_view(study_count=25_000), 25_000) is None
    assert not_followable_reason(topic_view(study_count=None), 25_000) is None
    assert not_followable_reason(topic_view(term="Arthritis", study_count=41_200), 25_000) == (
        "Arthritis has 41,200 studies; the limit is 25,000. Search for a narrower term."
    )
