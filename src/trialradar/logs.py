"""Logging setup shared by every entry point.

On Lambda the runtime owns the handler and the format: with `log_format = "JSON"`
(infra/lambda.tf) every record becomes one JSON line with timestamp, level,
message, logger and requestId, plus any `extra=` fields as top-level keys, and
an exception becomes one record with its stack trace. Locally uvicorn and the
migrate CLI print plain text. This module sets levels and caps records; it does
not touch handlers or formatters, so it is safe in both.

Cap: CloudWatch cuts a log event at 256 KB, which breaks a JSON line. A record
factory therefore truncates every record's message, and an exception's message
and stack trace, to MAX_FIELD_CHARS each, with a marker. An exception over the
cap is replaced in the record (never modified) by a stand-in with the same type
name, the truncated message and the innermost frames that fit. Extra fields are
not capped: keep them short.

`trialradar/__init__.py` calls `configure_logging()`, so it runs before any
module of the package imports a library that logs at import time.
"""

import logging
import traceback
import types
from typing import Any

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


# Per field (message, exception message, stack trace): three fields stay far
# below CloudWatch's 256 KB per event.
MAX_FIELD_CHARS = 16_384

ExcInfo = tuple[type[BaseException], BaseException, types.TracebackType | None]


def truncate(text: str, limit: int = MAX_FIELD_CHARS) -> str:
    if len(text) <= limit:
        return text
    return f"{text[:limit]} [truncated: {len(text) - limit} of {len(text)} characters]"


def _innermost_frames(tb: types.TracebackType | None) -> tuple[types.TracebackType | None, int]:
    """A copy of the traceback with the innermost frames whose formatted text
    fits the cap, and how many outer frames were dropped."""
    nodes = []
    while tb is not None:
        nodes.append(tb)
        tb = tb.tb_next
    kept: list[types.TracebackType] = []
    size = 0
    for node in reversed(nodes):
        (line,) = traceback.format_list(traceback.extract_tb(node, limit=1))
        if kept and size + len(line) > MAX_FIELD_CHARS:
            break
        kept.append(node)
        size += len(line)
    copy = None
    for node in kept:  # innermost first: build the chain from its end
        copy = types.TracebackType(copy, node.tb_frame, node.tb_lasti, node.tb_lineno)
    return copy, len(nodes) - len(kept)


def capped_exc_info(exc_info: ExcInfo) -> ExcInfo:
    exc_type, exc, tb = exc_info
    try:
        message = str(exc)
    except Exception:
        message = "<unprintable exception>"
    stack = sum(len(line) for line in traceback.format_list(traceback.extract_tb(tb)))
    if len(message) <= MAX_FIELD_CHARS and stack <= MAX_FIELD_CHARS:
        return exc_info
    kept_tb, dropped = _innermost_frames(tb)
    message = truncate(message)
    if dropped:
        message = f"{message} [stack trace: {dropped} outer frames dropped]"
    stand_in = type(
        exc_type.__name__,
        (Exception,),
        {"__module__": exc_type.__module__, "__qualname__": exc_type.__qualname__},
    )
    return stand_in, stand_in(message), kept_tb


def _cap(record: logging.LogRecord) -> logging.LogRecord:
    try:
        message = record.getMessage()
    except Exception:
        return record  # the formatter reports the bad format arguments itself
    if len(message) > MAX_FIELD_CHARS:
        record.msg, record.args = truncate(message), ()
    if record.exc_info and record.exc_info[0] is not None:
        record.exc_info = capped_exc_info(record.exc_info)
    return record


def _install_cap() -> None:
    previous = logging.getLogRecordFactory()
    if getattr(previous, "caps_records", False):
        return

    def factory(*args: Any, **kwargs: Any) -> logging.LogRecord:
        return _cap(previous(*args, **kwargs))

    factory.caps_records = True  # type: ignore[attr-defined]
    logging.setLogRecordFactory(factory)


def configure_logging() -> None:
    for name, level in QUIET_LOGGERS.items():
        logging.getLogger(name).setLevel(level)
    _install_cap()
