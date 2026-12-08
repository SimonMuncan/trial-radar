"""Ingestion: fetch changed trials, version them, enqueue summary tasks.

Communicates with the summary service only through the queue and the database
(enforced by import-linter).
"""

from dataclasses import dataclass

from trialradar.clients.ports import TrialSource


@dataclass(frozen=True, slots=True)
class IngestResult:
    fetched: int
    new_versions: int
    reenqueued: int


class IngestService:
    def __init__(self, source: TrialSource) -> None:
        self._source = source

    async def run(self) -> IngestResult:
        """One sync run.

        1. Read the last successful sync run.
        2. Fetch trials updated since then (pages fetched concurrently), normalize,
           decide versions.
        3. Store new versions and send {nct_id, version} to the summary queue.
        4. Re-enqueue versions that still have no summary (reconciliation).
        5. Record the finished sync run.
        """
        raise NotImplementedError
