"""AI processing: summarize and embed one trial version.

Communicates with ingestion only through the queue and the database
(enforced by import-linter).
"""

from trialradar.clients.ports import Embedder, LLMProvider, VectorStore


class SummaryService:
    def __init__(self, llm: LLMProvider, embedder: Embedder, vectors: VectorStore) -> None:
        self._llm = llm
        self._embedder = embedder
        self._vectors = vectors

    async def process(self, nct_id: str, version: int) -> None:
        """Summarize one trial version. Must be idempotent: SQS may deliver twice.

        1. Load the exact version from the database; skip if already summarized.
        2. Generate the summary, embed it.
        3. Put vector `nct_id#vN`, delete `nct_id#v(N-1)`.
        4. Store the summary for version N.
        """
        raise NotImplementedError
