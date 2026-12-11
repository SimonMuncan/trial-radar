"""List or release what ingestion gave up on (make quarantine,
make quarantine-release [ID=NCT... or ID=D...]).

python scripts/quarantine.py list
python scripts/quarantine.py release [NCT_ID | MESH_ID]
"""

import asyncio
import sys

from trialradar.config import get_settings
from trialradar.db.quarantine import SqlQuarantine
from trialradar.db.session import get_session_factory

ERROR_CHARS = 100


async def main(args: list[str]) -> int:
    if not args or args[0] not in ("list", "release") or len(args) > 2:
        print(
            "Usage: python scripts/quarantine.py list | release [NCT_ID | MESH_ID]", file=sys.stderr
        )
        return 2
    factory = get_session_factory()
    quarantine = SqlQuarantine(factory, max_attempts=get_settings().sync_max_attempts)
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
                f"and {released.topics} topic(s) (planned again)"
            )
            return 0
        trials, topics = await quarantine.held()
        print(f"Quarantined trials: {len(trials)}")
        for t in trials:
            print(
                f"  {t.nct_id}  first {t.first_seen_at:%Y-%m-%d %H:%M}  "
                f"last {t.last_seen_at:%Y-%m-%d %H:%M}  {t.error[:ERROR_CHARS]}"
            )
        print(f"Topics no longer planned: {len(topics)}")
        for topic in topics:
            print(f"  {topic.mesh_id}  {topic.term}  ({topic.load_failures} failed loads)")
        return 0
    finally:
        await factory.kw["bind"].dispose()


if __name__ == "__main__":
    sys.exit(asyncio.run(main(sys.argv[1:])))
