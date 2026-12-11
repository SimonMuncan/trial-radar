"""The ClinicalTrials.gov adapter against httpx.MockTransport: no network."""

import json
import logging
from collections.abc import Callable
from datetime import date
from pathlib import Path
from typing import Any

import httpx
import pytest

from trialradar.clients.clinicaltrials import (
    CATALOG_FIELDS,
    SORT,
    STUDY_FIELDS,
    ClinicalTrialsGovSource,
    query_params,
)
from trialradar.clients.ports import (
    InvalidPageToken,
    TrialQuery,
    TrialSourceError,
    TrialSourceUnavailable,
)

BASE_URL = "https://ctgov.test/api/v2"
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "ctgov"
Handler = Callable[[httpx.Request], httpx.Response]


def fixture_studies(*nct_ids: str) -> list[dict[str, Any]]:
    return [json.loads((FIXTURES / f"{nct_id}.json").read_text()) for nct_id in nct_ids]


def page_body(
    studies: list[dict[str, Any]], token: str | None = None, total: int | None = None
) -> dict[str, Any]:
    body: dict[str, Any] = {"studies": studies}
    if token is not None:
        body["nextPageToken"] = token
    if total is not None:
        body["totalCount"] = total
    return body


class Recorder:
    """Serves queued responses and records requests and sleeps."""

    def __init__(self, *responses: httpx.Response | Exception) -> None:
        self.responses = list(responses)
        self.requests: list[httpx.Request] = []
        self.sleeps: list[float] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)

    def params(self, index: int = -1) -> dict[str, str]:
        return dict(self.requests[index].url.params)


def source(
    recorder: Recorder, *, page_size: int = 1000, max_attempts: int = 3, budget: float = 20.0
) -> ClinicalTrialsGovSource:
    client = httpx.AsyncClient(transport=httpx.MockTransport(recorder.handle))
    return ClinicalTrialsGovSource(
        client,
        base_url=BASE_URL,
        page_size=page_size,
        max_attempts=max_attempts,
        retry_budget_seconds=budget,
        sleep=recorder.sleep,
    )


def ok(body: Any) -> httpx.Response:
    return httpx.Response(200, json=body)


# Query building


def test_topic_query_matches_the_term_and_its_narrower_terms() -> None:
    assert query_params(TrialQuery(mesh_id="D001172")) == {
        "query.term": "(AREA[ConditionMeshId]D001172 OR AREA[ConditionAncestorId]D001172)"
    }


def test_since_is_an_open_ended_last_update_range() -> None:
    assert query_params(TrialQuery(since=date(2026, 12, 8))) == {
        "query.term": "AREA[LastUpdatePostDate]RANGE[2026-12-08,MAX]"
    }


def test_all_parts_combine() -> None:
    query = TrialQuery(
        mesh_id="D000089183",
        statuses=("RECRUITING", "NOT_YET_RECRUITING"),
        since=date(2026, 1, 2),
        nct_ids=("NCT01711359", "NCT00650767"),
    )

    assert query_params(query) == {
        "query.term": "(AREA[ConditionMeshId]D000089183 OR AREA[ConditionAncestorId]D000089183)"
        " AND AREA[LastUpdatePostDate]RANGE[2026-01-02,MAX]",
        "filter.overallStatus": "RECRUITING,NOT_YET_RECRUITING",
        "filter.ids": "NCT01711359,NCT00650767",
    }


def test_an_empty_query_matches_everything() -> None:
    assert query_params(TrialQuery()) == {}


@pytest.mark.parametrize(
    "query",
    [
        TrialQuery(mesh_id="D001172) OR (AREA[Phase]PHASE1"),
        TrialQuery(mesh_id="Gout"),
        TrialQuery(statuses=("RECRUITING,COMPLETED",)),
        TrialQuery(statuses=("recruiting",)),
        TrialQuery(nct_ids=("NCT123",)),
        TrialQuery(nct_ids=("NCT01711359,NCT00650767",)),
    ],
    ids=["injected mesh", "term not id", "status list", "lowercase", "short id", "id list"],
)
def test_values_that_could_change_the_query_are_rejected(query: TrialQuery) -> None:
    with pytest.raises(ValueError):
        query_params(query)


def test_at_most_400_ids_go_into_one_request() -> None:
    ids = tuple(f"NCT{n:08d}" for n in range(401))

    assert query_params(TrialQuery(nct_ids=ids[:400]))["filter.ids"].count(",") == 399
    with pytest.raises(ValueError, match="at most 400"):
        query_params(TrialQuery(nct_ids=ids))


# Pages


async def test_first_page_asks_for_the_total_and_parses_the_page() -> None:
    studies = fixture_studies("NCT01711359", "NCT07231211")
    recorder = Recorder(ok(page_body(studies, token="next-1", total=3601)))

    page = await source(recorder, page_size=2).fetch_page(TrialQuery(mesh_id="D001172"), None)

    assert page.studies == studies
    assert page.next_page_token == "next-1"
    assert page.total_count == 3601
    request = recorder.requests[0]
    assert str(request.url).startswith(f"{BASE_URL}/studies?")
    assert recorder.params() == {
        "query.term": "(AREA[ConditionMeshId]D001172 OR AREA[ConditionAncestorId]D001172)",
        "fields": STUDY_FIELDS,
        "pageSize": "2",
        "sort": SORT,
        "countTotal": "true",
    }


async def test_later_pages_send_the_token_and_no_count() -> None:
    recorder = Recorder(ok(page_body([], token=None)))

    page = await source(recorder).fetch_page(TrialQuery(since=date(2026, 12, 8)), "tok-2")

    assert page.next_page_token is None
    assert page.total_count is None
    params = recorder.params()
    assert params["pageToken"] == "tok-2"
    assert "countTotal" not in params


async def test_catalog_page_requests_only_ids_and_condition_mesh() -> None:
    recorder = Recorder(ok(page_body([], token="c-1", total=615411)))

    page = await source(recorder).fetch_catalog_page(None)

    assert page.total_count == 615411
    assert recorder.params() == {
        "fields": CATALOG_FIELDS,
        "pageSize": "1000",
        "sort": SORT,
        "countTotal": "true",
    }


@pytest.mark.parametrize("token", ["", None, 5])
async def test_a_missing_or_empty_token_means_the_last_page(token: Any) -> None:
    recorder = Recorder(ok({"studies": [], "nextPageToken": token}))

    page = await source(recorder).fetch_page(TrialQuery(), "t")

    assert page.next_page_token is None


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(200, json={"items": []}),
        httpx.Response(200, json=[]),
    ],
    ids=["no studies", "not an object"],
)
async def test_an_unexpected_json_body_is_a_source_error(response: httpx.Response) -> None:
    with pytest.raises(TrialSourceError):
        await source(Recorder(response)).fetch_page(TrialQuery(), None)


def test_page_size_is_bounded() -> None:
    with pytest.raises(ValueError):
        source(Recorder(), page_size=1001)


# Errors and retries


async def test_invalid_page_token_is_recognized_and_not_retried() -> None:
    recorder = Recorder(httpx.Response(400, text="Incorrect pageToken format"))

    with pytest.raises(InvalidPageToken):
        await source(recorder).fetch_page(TrialQuery(), "broken")

    assert len(recorder.requests) == 1
    assert recorder.sleeps == []


@pytest.mark.parametrize("status", [400, 404, 422])
async def test_other_client_errors_fail_at_once(status: int) -> None:
    recorder = Recorder(
        httpx.Response(status, text="Parameter 'fields' contains invalid field name")
    )

    with pytest.raises(TrialSourceError) as raised:
        await source(recorder).fetch_page(TrialQuery(), None)

    assert not isinstance(raised.value, InvalidPageToken)
    assert len(recorder.requests) == 1


@pytest.mark.parametrize("status", [403, 429, 500, 502, 503, 504])
async def test_transient_status_is_retried_with_backoff(status: int) -> None:
    recorder = Recorder(httpx.Response(status), httpx.Response(status), ok(page_body([])))

    page = await source(recorder).fetch_page(TrialQuery(), None)

    assert page.studies == []
    assert recorder.sleeps == [1.0, 2.0]


BLOCKED = "<!doctype html><title>403</title>403 Forbidden"


async def test_a_403_html_page_is_retried_then_gives_up() -> None:
    """An edge block (HTML 403) is transient: retried within the attempts and
    the wait budget, then the source is unavailable (SQS retries the page)."""
    recorder = Recorder(*(httpx.Response(403, text=BLOCKED) for _ in range(3)))

    with pytest.raises(TrialSourceUnavailable) as raised:
        await source(recorder, max_attempts=3).fetch_page(TrialQuery(), None)

    assert "HTTP 403" in str(raised.value)
    assert len(recorder.requests) == 3
    assert recorder.sleeps == [1.0, 2.0]


async def test_a_200_that_is_not_json_is_retried() -> None:
    recorder = Recorder(httpx.Response(200, text="<html>maintenance</html>"), ok(page_body([])))

    page = await source(recorder).fetch_page(TrialQuery(), None)

    assert page.studies == []
    assert recorder.sleeps == [1.0]


async def test_a_200_that_is_never_json_makes_the_source_unavailable() -> None:
    recorder = Recorder(*(httpx.Response(200, text="<html>maintenance</html>") for _ in range(3)))

    with pytest.raises(TrialSourceUnavailable, match="not JSON"):
        await source(recorder, max_attempts=3).fetch_page(TrialQuery(), None)


async def test_timeouts_and_connection_errors_are_retried() -> None:
    recorder = Recorder(httpx.ReadTimeout("slow"), httpx.ConnectError("refused"), ok(page_body([])))

    await source(recorder).fetch_page(TrialQuery(), None)

    assert len(recorder.requests) == 3


async def test_retry_after_seconds_is_respected() -> None:
    recorder = Recorder(httpx.Response(429, headers={"Retry-After": "7"}), ok(page_body([])))

    await source(recorder).fetch_page(TrialQuery(), None)

    assert recorder.sleeps == [7.0]


async def test_retry_after_as_http_date_is_respected() -> None:
    recorder = Recorder(
        httpx.Response(503, headers={"Retry-After": "Wed, 21 Oct 2015 07:28:00 GMT"}),
        ok(page_body([])),
    )

    await source(recorder).fetch_page(TrialQuery(), None)

    assert recorder.sleeps == [0.0], "a date in the past means retry now"


async def test_exhausted_attempts_raise_unavailable() -> None:
    recorder = Recorder(httpx.Response(503), httpx.Response(503), httpx.Response(503))

    with pytest.raises(TrialSourceUnavailable):
        await source(recorder, max_attempts=3).fetch_page(TrialQuery(), None)

    assert len(recorder.requests) == 3
    assert recorder.sleeps == [1.0, 2.0]


async def test_a_wait_beyond_the_budget_gives_up_without_sleeping() -> None:
    recorder = Recorder(httpx.Response(429, headers={"Retry-After": "60"}))

    with pytest.raises(TrialSourceUnavailable):
        await source(recorder, budget=20.0).fetch_page(TrialQuery(), None)

    assert recorder.sleeps == []
    assert len(recorder.requests) == 1


async def test_total_wait_stays_within_the_budget() -> None:
    recorder = Recorder(*[httpx.Response(503)] * 10)

    with pytest.raises(TrialSourceUnavailable):
        await source(recorder, max_attempts=10, budget=10.0).fetch_page(TrialQuery(), None)

    assert recorder.sleeps == [1.0, 2.0, 4.0]
    assert sum(recorder.sleeps) <= 10.0


def test_unavailable_is_not_a_permanent_source_error() -> None:
    assert not issubclass(TrialSourceUnavailable, TrialSourceError)
    assert issubclass(InvalidPageToken, TrialSourceError)


async def test_retry_logs_carry_no_url_or_query(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger="trialradar.clients.clinicaltrials")
    recorder = Recorder(httpx.Response(503), ok(page_body([])))

    await source(recorder).fetch_page(TrialQuery(mesh_id="D001172", nct_ids=("NCT01711359",)), None)

    assert len(caplog.records) == 1
    record = caplog.records[0]
    assert record.__dict__["reason"] == "HTTP 503"
    assert record.__dict__["attempt"] == 1
    text = json.dumps({k: str(v) for k, v in record.__dict__.items()})
    for secret in ("D001172", "NCT01711359", "ctgov.test", "query.term"):
        assert secret not in text


# The frozen query stored on a sync run


FULL_QUERY = TrialQuery(
    mesh_id="D001172",
    statuses=("RECRUITING", "COMPLETED"),
    since=date(2026, 12, 8),
    nct_ids=("NCT01711359",),
)


@pytest.mark.parametrize("query", [TrialQuery(), FULL_QUERY], ids=["empty", "full"])
def test_query_round_trips_through_json(query: TrialQuery) -> None:
    stored = json.loads(json.dumps(query.to_json()))  # as jsonb would hand it back

    restored = TrialQuery.from_json(stored)

    assert restored == query
    assert query_params(restored) == query_params(query)


def test_stored_query_always_has_every_key() -> None:
    assert TrialQuery().to_json() == {"mesh_id": None, "statuses": [], "since": None, "nct_ids": []}


@pytest.mark.parametrize(
    "stored",
    [
        {},
        {"mesh_id": None, "statuses": [], "since": None},
        {"mesh_id": None, "statuses": [], "since": None, "nct_ids": [], "extra": 1},
        {"mesh_id": 5, "statuses": [], "since": None, "nct_ids": []},
        {"mesh_id": None, "statuses": "RECRUITING", "since": None, "nct_ids": []},
        {"mesh_id": None, "statuses": [], "since": "08.12.2026", "nct_ids": []},
        {"mesh_id": None, "statuses": [], "since": None, "nct_ids": [1]},
    ],
    ids=[
        "empty",
        "missing key",
        "extra key",
        "mesh not str",
        "statuses not list",
        "bad date",
        "id not str",
    ],
)
def test_from_json_rejects_what_to_json_never_produces(stored: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        TrialQuery.from_json(stored)
