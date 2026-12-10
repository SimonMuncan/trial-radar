"""Logging setup shared by every entry point.

On Lambda the runtime owns the handler and the format: with `log_format = "JSON"`
(infra/lambda.tf) every record becomes one JSON line with timestamp, level,
message, logger and requestId, plus any `extra=` fields as top-level keys, and
an exception becomes one record with its stack trace. Locally uvicorn and the
migrate CLI print plain text. This module only sets levels, so it is safe in
both and does not touch handlers.

`trialradar/__init__.py` calls `configure_logging()`, so it runs before any
module of the package imports a library that logs at import time.
"""

import logging

# Libraries whose INFO output is noise: Alembic announces every plugin it loads,
# botocore where it found credentials and endpoints on every cold start, Mangum
# a plain access line that ours replaces (its unhandled-error record is ERROR
# and stays). httpx and httpcore log every request URL with its query string,
# which our logs never carry (the ClinicalTrials.gov adapter logs status and
# attempt instead).
QUIET_LOGGERS = {
    "alembic.runtime.plugins": logging.WARNING,
    "botocore": logging.WARNING,
    "httpcore": logging.WARNING,
    "httpx": logging.WARNING,
    "mangum.http": logging.WARNING,
}


def configure_logging() -> None:
    for name, level in QUIET_LOGGERS.items():
        logging.getLogger(name).setLevel(level)
