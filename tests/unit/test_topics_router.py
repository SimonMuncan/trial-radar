"""The topics, bundles and admin-bundles routers over a TopicService with a fake
repository and queue."""

import uuid
from collections.abc import Iterator
from datetime import timedelta

import pytest
from fastapi.testclient import TestClient

from trialradar.api.app import create_app
from trialradar.api.deps import CurrentUser, current_user, get_topic_service
from trialradar.clients.ports import (
    BundleExists,
    BundleUpdate,
    FollowChange,
    FollowLimitReached,
    FollowPolicy,
    InvalidBundleState,
    StartedLoad,
    TopicNotFound,
    TopicsBusy,
    TopicTooBroad,
    TrialFilter,
)
from trialradar.domain.follows import FirstLoad
from trialradar.topics.service import ACTIVE_STATUSES, TopicService

from .topic_fakes import FakeQueue, FakeTopicRepository, topic_view, trial_row

USER_ID = uuid.UUID("00000000-0000-4000-8000-000000000001")
GOUT = "D006073"
POLICY = FollowPolicy(
    topic_max_studies=25_000, max_followed_topics=50, reload_after=timedelta(hours=24)
)
STARTED = FollowChange(
    changed=True,
    topics={GOUT: FirstLoad.STARTED},
    started=(StartedLoad(uuid.uuid4(), GOUT),),
)


@pytest.fixture
def repo() -> FakeTopicRepository:
    return FakeTopicRepository()


@pytest.fixture
def client(repo: FakeTopicRepository) -> Iterator[TestClient]:
    app = create_app()
    service = TopicService(repo, FakeQueue(), POLICY, search_max_results=20)
    app.dependency_overrides[get_topic_service] = lambda: service
    app.dependency_overrides[current_user] = lambda: CurrentUser(
        id=USER_ID, sub="sub", groups=frozenset()
    )
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture
def admin(client: TestClient) -> TestClient:
    app = client.app
    app.dependency_overrides[current_user] = lambda: CurrentUser(  # type: ignore[attr-defined]
        id=USER_ID, sub="sub", groups=frozenset({"admin"})
    )
    return client


# Following


def test_a_follow_that_starts_a_first_load_is_accepted(
    client: TestClient, repo: FakeTopicRepository
) -> None:
    repo.change = STARTED

    response = client.put(f"/me/topics/{GOUT}")

    assert response.status_code == 202
    assert response.json() == {
        "changed": True,
        "topics": [{"mesh_id": GOUT, "first_load": "started"}],
    }


@pytest.mark.parametrize("decision", [FirstLoad.LOADED, FirstLoad.RECENTLY_LOADED])
def test_a_follow_without_a_new_load_is_ok_and_says_why(
    client: TestClient, repo: FakeTopicRepository, decision: FirstLoad
) -> None:
    repo.change = FollowChange(changed=True, topics={GOUT: decision})

    response = client.put(f"/me/topics/{GOUT}")

    assert response.status_code == 200
    assert response.json()["topics"] == [{"mesh_id": GOUT, "first_load": decision.value}]


@pytest.mark.parametrize(
    ("error", "status", "detail"),
    [
        (
            TopicTooBroad("Arthritis", 41_200, 25_000),
            422,
            "Arthritis has 41,200 studies; the limit is 25,000. Search for a narrower term.",
        ),
        (FollowLimitReached(50), 422, "You follow 50 topics, the maximum; unfollow one first."),
        (TopicNotFound(GOUT), 404, f"Unknown topic {GOUT}."),
        (TopicsBusy(), 503, "Topics are being updated; retry in a few seconds."),
    ],
)
def test_follow_errors(
    client: TestClient,
    repo: FakeTopicRepository,
    error: Exception,
    status: int,
    detail: str,
) -> None:
    repo.error = error

    response = client.put(f"/me/topics/{GOUT}")

    assert (response.status_code, response.json()) == (status, {"detail": detail})


def test_busy_topics_ask_the_client_to_retry_after_the_lock_timeout(
    client: TestClient, repo: FakeTopicRepository
) -> None:
    repo.error = TopicsBusy()

    response = client.put("/me/bundles/rheumatology")

    assert response.status_code == 503
    assert response.headers["Retry-After"] == "5"


@pytest.mark.parametrize("mesh_id", ["gout", "D0060", "D00607300", "C000123"])
def test_a_malformed_mesh_id_is_rejected(client: TestClient, mesh_id: str) -> None:
    assert client.put(f"/me/topics/{mesh_id}").status_code == 422


def test_bundle_follow_reports_every_topic(client: TestClient, repo: FakeTopicRepository) -> None:
    repo.change = FollowChange(
        changed=True,
        topics={GOUT: FirstLoad.LOADED, "D008180": FirstLoad.STARTED},
        started=(StartedLoad(uuid.uuid4(), "D008180"),),
    )

    response = client.put("/me/bundles/rheumatology")

    assert response.status_code == 202
    assert [t["first_load"] for t in response.json()["topics"]] == ["loaded", "started"]
    assert repo.calls == [("follow_bundle", "rheumatology")]


# Search and topics


def test_search_marks_topics_too_broad_to_follow(
    client: TestClient, repo: FakeTopicRepository
) -> None:
    repo.found = [
        topic_view(mesh_id="D001168", term="Arthritis", study_count=41_200, loaded_at=None),
        topic_view(followed_directly=True, via_bundles=("rheumatology",)),
    ]

    response = client.get("/topics", params={"q": "arthritis"})

    assert response.status_code == 200
    broad, gout = response.json()
    assert (broad["followable"], broad["load"]) == (False, "not_loaded")
    assert broad["not_followable_reason"].startswith("Arthritis has 41,200 studies")
    assert gout["followable"] and gout["not_followable_reason"] is None
    assert (gout["followed_directly"], gout["via_bundles"]) == (True, ["rheumatology"])


@pytest.mark.parametrize("q", ["", "g", "x" * 101])
def test_search_needs_two_to_a_hundred_characters(client: TestClient, q: str) -> None:
    assert client.get("/topics", params={"q": q}).status_code == 422


# Trial overview


def test_the_overview_says_as_of_when_and_whether_followed(
    client: TestClient, repo: FakeTopicRepository
) -> None:
    repo.topic = topic_view(loading=True, has_followers=False)
    repo.rows = [trial_row("NCT00000001"), trial_row("NCT00000002")]

    response = client.get(f"/topics/{GOUT}/trials", params={"limit": 1})

    assert response.status_code == 200
    body = response.json()
    assert body["load"] == "loading"
    assert body["loaded_at"] == "2026-12-01T06:00:00Z"
    assert body["has_followers"] is False
    assert body["statuses"] == list(ACTIVE_STATUSES)
    assert [t["nct_id"] for t in body["trials"]] == ["NCT00000001"]
    assert body["next_after"] == "NCT00000001"


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        ({}, TrialFilter(statuses=ACTIVE_STATUSES)),
        ({"status": "all"}, TrialFilter()),
        ({"status": ["all", "RECRUITING"]}, TrialFilter()),
        (
            {"status": ["RECRUITING", "COMPLETED"], "phase": "PHASE3", "country": "Germany"},
            TrialFilter(
                statuses=("COMPLETED", "RECRUITING"), phases=("PHASE3",), countries=("Germany",)
            ),
        ),
    ],
)
def test_the_overview_filters(
    client: TestClient,
    repo: FakeTopicRepository,
    params: dict[str, str | list[str]],
    expected: TrialFilter,
) -> None:
    assert client.get(f"/topics/{GOUT}/trials", params=params).status_code == 200

    (call,) = [c for c in repo.calls if c[0] == "trials"]
    assert call[2] == expected


@pytest.mark.parametrize(
    "params", [{"status": "RUNNING"}, {"phase": "PHASE5"}, {"after": "NCT1"}, {"limit": 101}]
)
def test_the_overview_rejects_unknown_filter_values(
    client: TestClient, params: dict[str, str]
) -> None:
    assert client.get(f"/topics/{GOUT}/trials", params=params).status_code == 422


def test_the_overview_of_a_topic_never_loaded_is_a_conflict(
    client: TestClient, repo: FakeTopicRepository
) -> None:
    repo.topic = topic_view(loaded_at=None, loading=True)

    response = client.get(f"/topics/{GOUT}/trials")

    assert response.status_code == 409
    assert response.json() == {"detail": "No trials for Gout yet: its first load is running."}


# Admin


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/admin/bundles"),
        ("POST", "/admin/bundles"),
        ("PATCH", "/admin/bundles/rheumatology"),
        ("PUT", f"/admin/bundles/rheumatology/topics/{GOUT}"),
        ("DELETE", f"/admin/bundles/rheumatology/topics/{GOUT}"),
    ],
)
def test_bundle_curation_is_for_admins_only(
    client: TestClient, repo: FakeTopicRepository, method: str, path: str
) -> None:
    body = {"slug": "x", "name": "X"} if method == "POST" else {}

    assert client.request(method, path, json=body).status_code == 403
    assert repo.calls == []


def test_an_admin_creates_an_unpublished_bundle(
    admin: TestClient, repo: FakeTopicRepository
) -> None:
    response = admin.post("/admin/bundles", json={"slug": "vasculitis", "name": "Vasculitis"})

    assert response.status_code == 201
    assert (response.json()["slug"], response.json()["published"]) == ("vasculitis", False)


@pytest.mark.parametrize("slug", ["Vasculitis", "-x", "a--b", "a b", "x" * 65])
def test_a_bundle_slug_is_lowercase_words_joined_by_hyphens(admin: TestClient, slug: str) -> None:
    assert admin.post("/admin/bundles", json={"slug": slug, "name": "X"}).status_code == 422


def test_a_taken_slug_is_a_conflict(admin: TestClient, repo: FakeTopicRepository) -> None:
    repo.error = BundleExists("rheumatology")

    response = admin.post("/admin/bundles", json={"slug": "rheumatology", "name": "R"})

    assert response.status_code == 409


def test_publishing_returns_the_bundle_and_the_loads_it_started(
    admin: TestClient, repo: FakeTopicRepository
) -> None:
    repo.change = STARTED

    response = admin.patch("/admin/bundles/rheumatology", json={"published": True})

    assert response.status_code == 202
    assert response.json()["bundle"]["slug"] == "rheumatology"
    assert response.json()["follows"]["topics"] == [{"mesh_id": GOUT, "first_load": "started"}]
    assert repo.calls[0] == ("update_bundle", "rheumatology", BundleUpdate(published=True))


def test_publishing_an_archived_bundle_is_a_conflict(
    admin: TestClient, repo: FakeTopicRepository
) -> None:
    repo.error = InvalidBundleState("Bundle rheumatology is archived ...")

    assert admin.patch("/admin/bundles/rheumatology", json={"published": True}).status_code == 409


def test_adding_a_too_broad_topic_to_a_bundle_is_refused(
    admin: TestClient, repo: FakeTopicRepository
) -> None:
    repo.error = TopicTooBroad("Arthritis", 41_200, 25_000)

    response = admin.put("/admin/bundles/rheumatology/topics/D001168")

    assert response.status_code == 422
