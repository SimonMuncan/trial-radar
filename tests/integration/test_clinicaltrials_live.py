"""The adapter against the live ClinicalTrials.gov API (needs internet).

Unit tests cover behaviour with a mock transport; these check the contract
mocks cannot: field names, the Essie syntax, paging and the token error.
Small pages keep the load on the public API negligible.
"""

from collections.abc import AsyncIterator
from datetime import date, timedelta

import httpx
import pytest

from trialradar.clients.clinicaltrials import ClinicalTrialsGovSource
from trialradar.clients.ports import InvalidPageToken, TrialQuery
from trialradar.config import get_settings
from trialradar.domain.versioning import topic_ids

pytestmark = [pytest.mark.integration, pytest.mark.live]

GOUT = "D006073"


@pytest.fixture
async def ctgov() -> AsyncIterator[ClinicalTrialsGovSource]:
    settings = get_settings()
    async with httpx.AsyncClient(timeout=settings.ctgov_timeout_seconds) as client:
        yield ClinicalTrialsGovSource(
            client,
            base_url=settings.ctgov_base_url,
            page_size=5,
            max_attempts=settings.ctgov_max_attempts,
            retry_budget_seconds=settings.ctgov_retry_budget_seconds,
        )


async def test_topic_pages_carry_full_studies_and_follow_tokens(
    ctgov: ClinicalTrialsGovSource,
) -> None:
    query = TrialQuery(mesh_id=GOUT)

    first = await ctgov.fetch_page(query, None)
    second = await ctgov.fetch_page(query, first.next_page_token)

    assert first.total_count is not None and first.total_count > 10
    assert len(first.studies) == 5
    study = first.studies[0]
    assert set(study) == {"protocolSection", "derivedSection", "hasResults"}
    assert all(GOUT in topic_ids(s) for s in first.studies)
    ids = [
        s["protocolSection"]["identificationModule"]["nctId"]
        for s in (*first.studies, *second.studies)
    ]
    assert len(set(ids)) == 10, "the second page continues the first"
    assert second.total_count is None


async def test_ids_status_and_since_filters_combine_with_a_topic(
    ctgov: ClinicalTrialsGovSource,
) -> None:
    first = await ctgov.fetch_page(TrialQuery(mesh_id=GOUT), None)
    ids = tuple(s["protocolSection"]["identificationModule"]["nctId"] for s in first.studies[:3])

    by_ids = await ctgov.fetch_page(TrialQuery(mesh_id=GOUT, nct_ids=ids), None)
    other_topic = await ctgov.fetch_page(TrialQuery(mesh_id="D001249", nct_ids=ids), None)
    recent = await ctgov.fetch_page(TrialQuery(since=date.today() - timedelta(days=7)), None)
    recruiting = await ctgov.fetch_page(TrialQuery(mesh_id=GOUT, statuses=("RECRUITING",)), None)

    assert by_ids.total_count == 3
    assert other_topic.total_count == 0, "asthma does not match these gout trials"
    assert recent.total_count is not None and recent.total_count > 0
    assert all(
        s["protocolSection"]["statusModule"]["overallStatus"] == "RECRUITING"
        for s in recruiting.studies
    )


async def test_catalog_page_holds_only_ids_and_condition_mesh(
    ctgov: ClinicalTrialsGovSource,
) -> None:
    page = await ctgov.fetch_catalog_page(None)

    assert page.total_count is not None and page.total_count > 500_000
    for study in page.studies:
        assert set(study["protocolSection"]) == {"identificationModule"}
        assert set(study.get("derivedSection", {})) <= {"conditionBrowseModule"}


async def test_a_broken_page_token_is_recognized(ctgov: ClinicalTrialsGovSource) -> None:
    with pytest.raises(InvalidPageToken):
        await ctgov.fetch_page(TrialQuery(mesh_id=GOUT), "not-a-real-token")
