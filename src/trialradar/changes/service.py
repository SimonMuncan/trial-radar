"""Change detection: the sweep that turns new trial versions into
trial_changes rows. Depends only on ports and the domain.

One sweep (a detect_changes message on the ingest queue) classifies up to
`batch_size` transitions without a row, in one transaction. After the commit
it asks for the next sweep when the batch was full, then sends one explain
message per significant row it inserted.

Detection is separate from ingest: a diff bug never blocks storing a page.
Ingest asks for a sweep when a run finishes with new versions, and the daily
plan always does, so a lost message is recovered within a day. If sending
the explain messages fails after the commit, the rows stay 'pending' and the
daily plan sends them again (the explain reconciliation).

A transition whose diff raises is stored with its classify_error, no changes
and not significant, so it is not retried forever; the sweep goes on. Its
ERROR log names the trial and the error type, never document text.
"""

import logging
from dataclasses import dataclass

from trialradar.clients.ports import (
    ChangeRepository,
    DetectedChange,
    DetectionQueue,
    ExplainQueue,
    VersionTransition,
)
from trialradar.domain.changes import RULES_VERSION, diff_versions, template_text

logger = logging.getLogger(__name__)

CLASSIFY_ERROR_LIMIT = 1000


@dataclass(frozen=True, slots=True)
class DetectResult:
    transitions: int
    stored: int
    significant: int
    errors: int
    more: bool


class ChangeDetector:
    def __init__(
        self,
        repository: ChangeRepository,
        detection_queue: DetectionQueue,
        explain_queue: ExplainQueue,
        *,
        batch_size: int,
    ) -> None:
        self._repo = repository
        self._detection = detection_queue
        self._explain = explain_queue
        self._batch_size = batch_size

    async def detect(self) -> DetectResult:
        async with self._repo.detection_batch(self._batch_size) as batch:
            rows = [classify(t) for t in batch.transitions]
            stored = await batch.store(rows)
            transitions = len(batch.transitions)
        more = transitions >= self._batch_size
        if more:
            await self._detection.request_detection()
        significant = [change.id for change in stored if change.significant]
        if significant:
            await self._explain.send_explanations(significant)
        result = DetectResult(
            transitions=transitions,
            stored=len(stored),
            significant=len(significant),
            errors=sum(1 for row in rows if row.classify_error),
            more=more,
        )
        logger.info(
            "Changes detected",
            extra={
                "transitions": result.transitions,
                "stored": result.stored,
                "significant": result.significant,
                "errors": result.errors,
                "more": result.more,
            },
        )
        return result


def classify(transition: VersionTransition) -> DetectedChange:
    """The row for one transition; a diff that raises becomes classify_error."""
    try:
        diff = diff_versions(transition.prev_data, transition.curr_data)
        changes = [change.as_json() for change in diff.changes]
        template = template_text(diff)
    except Exception as exc:
        logger.error(
            "Change classification failed: stored without changes",
            exc_info=False,
            extra={
                "nct_id": transition.nct_id,
                "to_version": transition.to_version,
                "error_type": type(exc).__name__,
            },
        )
        return DetectedChange(
            nct_id=transition.nct_id,
            to_version=transition.to_version,
            source_updated_on=transition.source_updated_on,
            rules_version=RULES_VERSION,
            significant=False,
            change_types=[],
            changes=[],
            classify_error=f"{type(exc).__name__}: {exc}"[:CLASSIFY_ERROR_LIMIT],
            template_text=None,
        )
    return DetectedChange(
        nct_id=transition.nct_id,
        to_version=transition.to_version,
        source_updated_on=transition.source_updated_on,
        rules_version=RULES_VERSION,
        significant=diff.significant,
        change_types=diff.change_types,
        changes=changes,
        classify_error=None,
        template_text=template,
    )
