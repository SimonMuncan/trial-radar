"""List or release what ingestion gave up on (make quarantine,
make quarantine-release [ID=NCT... or ID=D...]).

python scripts/quarantine.py list
python scripts/quarantine.py release [NCT_ID | MESH_ID]
"""

import asyncio
import sys
from datetime import datetime, timedelta

from trialradar.config import get_settings
from trialradar.db.quarantine import SqlQuarantine
from trialradar.db.session import get_session_factory

ERROR_CHARS = 100


def when(moment: datetime | None, never: str) -> str:
    return f"{moment:%Y-%m-%d %H:%M} UTC" if moment else never


async def main(args: list[str]) -> int:
    if not args or args[0] not in ("list", "release") or len(args) > 2:
        print(
            "Usage: python scripts/quarantine.py list | release [NCT_ID | MESH_ID]", file=sys.stderr
        )
        return 2
    factory = get_session_factory()
    settings = get_settings()
    quarantine = SqlQuarantine(
        factory,
        max_attempts=settings.sync_max_attempts,
        max_backoff=timedelta(days=settings.sync_max_backoff_days),
    )
    try:
        if args[0] == "release":
            target = args[1] if len(args) == 2 and args[1] else None
            try:
                released = await quarantine.release(target)
            except ValueError as exc:
                print(exc, file=sys.stderr)
                return 2
            print(
                f"OK    released {released.trials} trial(s) (queued for the next backfill) "
                f"and {released.topics} topic(s) (loaded by the next plan)"
            )
            return 0
        trials, topics = await quarantine.held()
        print(f"Quarantined trials: {len(trials)}")
        for t in trials:
            print(
                f"  {t.nct_id}  {t.reason:<15}  last {when(t.last_seen_at, '-')}  "
                f"next retry {when(t.next_retry_at, 'manual release only')}"
            )
            print(f"      {t.error[:ERROR_CHARS]}")
        print(f"Topics backed off: {len(topics)}")
        for topic in topics:
            print(
                f"  {topic.mesh_id}  {topic.term}  {topic.load_failures} failed loads  "
                f"next retry {when(topic.next_retry_at, 'next plan')}"
            )
        return 0
    finally:
        await factory.kw["bind"].dispose()


if __name__ == "__main__":
    sys.exit(asyncio.run(main(sys.argv[1:])))
