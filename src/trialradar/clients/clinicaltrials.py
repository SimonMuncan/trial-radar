"""ClinicalTrials.gov API v2 adapter for the TrialSource port.

Behaviour verified against the live API (version 2.0.5, 2026-12-10):

- A topic with its narrower terms is the Essie expression
  `AREA[ConditionMeshId]X OR AREA[ConditionAncestorId]X`; `filter.ids` and
  `filter.overallStatus` combine with it.
- Paging is by opaque `pageToken`. A malformed or expired token is HTTP 400
  with the plain-text body "Incorrect pageToken format". A token is not bound
  to its query: sent with another query it silently returns some page of that
  query, so callers must repeat the exact query for every page of a run.
- Sorting by NCTId is not supported (400). Results are sorted by
  LastUpdatePostDate ascending: when the registry refreshes during a run,
  updated studies move to the end instead of reshuffling earlier pages.
- Error bodies are plain text, not JSON; there are no rate-limit headers.

Retries: timeouts, connection errors, 403, 429, 5xx and a 200 whose body is
not JSON are retried with exponential backoff (Retry-After respected) within
`max_attempts` and a total waiting budget, then raise TrialSourceUnavailable. Other 4xx raise
TrialSourceError at once. Logs carry the status and attempt, never the URL or
its query string.
"""

import asyncio
import logging
import re
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

from trialradar.clients.ports import (
    InvalidPageToken,
    TrialPage,
    TrialQuery,
    TrialSourceError,
    TrialSourceUnavailable,
)

logger = logging.getLogger(__name__)

STUDY_FIELDS = "protocolSection,derivedSection,hasResults"
CATALOG_FIELDS = (
    "NCTId,"
    "derivedSection.conditionBrowseModule.meshes,"
    "derivedSection.conditionBrowseModule.ancestors"
)
SORT = "LastUpdatePostDate:asc"
# The server answers 414 from ~8 KB of URL; each NCT ID in filter.ids costs 14
# characters (comma encoded), so 400 IDs stay near 5.8 KB with every parameter.
MAX_IDS_PER_REQUEST = 400

# Values interpolated into the Essie expression or filters are validated, so a
# bad value can never change the meaning of the query.
MESH_ID = re.compile(r"D\d{6,9}")
NCT_ID = re.compile(r"NCT\d{8}")
STATUS = re.compile(r"[A-Z_]+")

# 403 too: the API's edge answers a firewall or rate-limit block with an HTML
# 403, which passes; a real refusal still ends in TrialSourceUnavailable once
# the attempts or the wait budget are spent.
RETRY_STATUSES = frozenset({403, 429, 500, 502, 503, 504})
BACKOFF_BASE_SECONDS = 1.0

Sleep = Callable[[float], Awaitable[None]]


def query_params(query: TrialQuery) -> dict[str, str]:
    """The request parameters for a query (without paging and fields)."""
    terms: list[str] = []
    params: dict[str, str] = {}
    if query.mesh_id is not None:
        if not MESH_ID.fullmatch(query.mesh_id):
            raise ValueError(f"not a MeSH descriptor id: {query.mesh_id!r}")
        m = query.mesh_id
        terms.append(f"(AREA[ConditionMeshId]{m} OR AREA[ConditionAncestorId]{m})")
    if query.since is not None:
        terms.append(f"AREA[LastUpdatePostDate]RANGE[{query.since.isoformat()},MAX]")
    if terms:
        params["query.term"] = " AND ".join(terms)
    if query.statuses:
        bad = [s for s in query.statuses if not STATUS.fullmatch(s)]
        if bad:
            raise ValueError(f"not an overallStatus value: {bad!r}")
        params["filter.overallStatus"] = ",".join(query.statuses)
    if query.nct_ids:
        bad = [i for i in query.nct_ids if not NCT_ID.fullmatch(i)]
        if bad:
            raise ValueError(f"not an NCT ID: {bad!r}")
        if len(query.nct_ids) > MAX_IDS_PER_REQUEST:
            raise ValueError(
                f"{len(query.nct_ids)} NCT IDs in one request; at most {MAX_IDS_PER_REQUEST}"
            )
        params["filter.ids"] = ",".join(query.nct_ids)
    return params


def _retry_after_seconds(response: httpx.Response) -> float | None:
    """Retry-After as seconds (a number or an HTTP date), or None."""
    value = response.headers.get("Retry-After")
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        return max(0.0, (parsedate_to_datetime(value) - datetime.now(UTC)).total_seconds())
    except (TypeError, ValueError):
        return None


def _parse_page(body: Any) -> TrialPage:
    if not isinstance(body, Mapping) or not isinstance(body.get("studies"), list):
        raise TrialSourceError("unexpected response shape: no studies list")
    token = body.get("nextPageToken")
    total = body.get("totalCount")
    return TrialPage(
        studies=body["studies"],
        next_page_token=token if isinstance(token, str) and token else None,
        total_count=total if isinstance(total, int) else None,
    )


class ClinicalTrialsGovSource:
    """TrialSource over the public API. The caller owns the httpx client."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        base_url: str,
        page_size: int,
        max_attempts: int,
        retry_budget_seconds: float,
        sleep: Sleep = asyncio.sleep,
    ) -> None:
        if not 1 <= page_size <= 1_000:
            raise ValueError("page_size must be between 1 and 1000")
        self._client = client
        self._url = base_url.rstrip("/") + "/studies"
        self._page_size = page_size
        self._max_attempts = max(1, max_attempts)
        self._retry_budget = max(0.0, retry_budget_seconds)
        self._sleep = sleep

    async def fetch_page(self, query: TrialQuery, page_token: str | None) -> TrialPage:
        params = query_params(query)
        params["fields"] = STUDY_FIELDS
        return await self._get_page(params, page_token)

    async def fetch_catalog_page(self, page_token: str | None) -> TrialPage:
        return await self._get_page({"fields": CATALOG_FIELDS}, page_token)

    async def _get_page(self, params: dict[str, str], page_token: str | None) -> TrialPage:
        params = {**params, "pageSize": str(self._page_size), "sort": SORT}
        if page_token is None:
            params["countTotal"] = "true"
        else:
            params["pageToken"] = page_token
        return _parse_page(await self._get_with_retries(params))

    async def _get_with_retries(self, params: dict[str, str]) -> Any:
        """The JSON body of a 200 response. A 200 whose body is not JSON (an
        error page from a proxy) is retried like a 5xx."""
        waited = 0.0
        for attempt in range(1, self._max_attempts + 1):
            retry_after: float | None = None
            try:
                response = await self._client.get(self._url, params=params)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                reason = type(exc).__name__
            else:
                if response.status_code == 200:
                    try:
                        return response.json()
                    except ValueError:
                        reason = "HTTP 200 with a body that is not JSON"
                elif response.status_code not in RETRY_STATUSES:
                    raise self._client_error(response)
                else:
                    reason = f"HTTP {response.status_code}"
                    retry_after = _retry_after_seconds(response)

            if attempt == self._max_attempts:
                break
            delay = (
                retry_after
                if retry_after is not None
                else BACKOFF_BASE_SECONDS * 2 ** (attempt - 1)
            )
            if waited + delay > self._retry_budget:
                logger.warning(
                    "ClinicalTrials.gov retry wait exceeds the budget",
                    extra={"reason": reason, "attempt": attempt, "wait_seconds": delay},
                )
                break
            logger.warning(
                "ClinicalTrials.gov request failed, retrying",
                extra={"reason": reason, "attempt": attempt, "wait_seconds": delay},
            )
            await self._sleep(delay)
            waited += delay
        raise TrialSourceUnavailable(
            f"ClinicalTrials.gov unavailable after {attempt} attempt(s): {reason}"
        )

    @staticmethod
    def _client_error(response: httpx.Response) -> TrialSourceError:
        detail = response.text[:200].strip()
        if response.status_code == 400 and "pageToken" in detail:
            return InvalidPageToken(detail)
        return TrialSourceError(f"HTTP {response.status_code}: {detail}")
