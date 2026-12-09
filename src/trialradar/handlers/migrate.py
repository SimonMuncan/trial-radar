"""Lambda entry point that applies database migrations (alembic upgrade head).

Invoked explicitly by the deploy flow (`make migrate-lambda` locally) before a new
API version goes live; reserved concurrency 1 keeps two runs from overlapping.

Synchronous on purpose, unlike the other handlers: Alembic's environment runs its
own event loop, so this handler must not run inside one (see db.migrate.upgrade).
A failed migration raises, so the invocation reports a FunctionError.
"""

import logging
from typing import Any

from trialradar.db.migrate import head_revision, upgrade

logging.getLogger("alembic").setLevel(logging.INFO)


def handler(event: Any, context: Any) -> dict[str, str | None]:
    upgrade()
    return {"status": "ok", "revision": head_revision()}
