import json
import logging
import traceback
from collections.abc import Iterator

import pytest

from trialradar.logs import MAX_FIELD_CHARS, QUIET_LOGGERS, configure_logging


@pytest.fixture(autouse=True)
def restore_levels() -> Iterator[None]:
    saved = {name: logging.getLogger(name).level for name in QUIET_LOGGERS}
    yield
    for name, level in saved.items():
        logging.getLogger(name).setLevel(level)


def test_quiets_alembic_plugin_announcements() -> None:
    logging.getLogger("alembic.runtime.plugins").setLevel(logging.NOTSET)

    configure_logging()

    assert logging.getLogger("alembic.runtime.plugins").level == logging.WARNING


def test_leaves_migration_progress_visible() -> None:
    """`Running upgrade ...` comes from alembic.runtime.migration and must stay at INFO."""
    logging.getLogger("alembic").setLevel(logging.INFO)

    configure_logging()

    assert logging.getLogger("alembic.runtime.migration").isEnabledFor(logging.INFO)
    assert not logging.getLogger("alembic.runtime.plugins").isEnabledFor(logging.INFO)


def test_quiets_botocore_startup_messages() -> None:
    configure_logging()

    assert not logging.getLogger("botocore.credentials").isEnabledFor(logging.INFO)
    assert logging.getLogger("botocore.credentials").isEnabledFor(logging.WARNING)


def test_package_import_applies_the_levels_before_libraries_load() -> None:
    import subprocess
    import sys

    code = "import logging, trialradar; print(logging.getLogger('alembic.runtime.plugins').level)"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)

    assert out.stdout.strip() == str(logging.WARNING)


def test_request_urls_with_query_strings_are_never_logged() -> None:
    configure_logging()

    assert not logging.getLogger("httpx").isEnabledFor(logging.INFO)
    assert not logging.getLogger("httpcore.http11").isEnabledFor(logging.INFO)


# The cap on record size


class Lambdaish(logging.Formatter):
    """The fields awslambdaric's JsonFormatter builds from a record."""

    def format(self, record: logging.LogRecord) -> str:
        fields: dict[str, object] = {"message": record.getMessage()}
        if record.exc_info:
            exc_type, exc, tb = record.exc_info
            fields |= {
                "errorType": exc_type.__name__ if exc_type else None,
                "errorMessage": str(exc),
                "stackTrace": traceback.format_tb(tb),
            }
        return json.dumps(fields)


@pytest.fixture
def capture() -> Iterator[list[str]]:
    configure_logging()
    lines: list[str] = []

    class Collect(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            lines.append(self.format(record))

    handler = Collect()
    handler.setFormatter(Lambdaish())
    logger = logging.getLogger("trialradar.test_cap")
    logger.addHandler(handler)
    logger.propagate = False
    yield lines
    logger.removeHandler(handler)


class HugeError(Exception):
    pass


def ping(depth: int) -> None:
    if depth == 0:
        raise HugeError("deep")
    pong(depth - 1)


def pong(depth: int) -> None:
    ping(depth - 1)


def test_a_huge_exception_becomes_a_line_cloudwatch_keeps(capture: list[str]) -> None:
    """The failed page's error message carried 32,000 SQL parameters (262 KB)."""
    error = HugeError("INSERT INTO trial_topics ... " + "($1::VARCHAR, $2::VARCHAR), " * 10_000)
    try:
        raise error
    except HugeError:
        logging.getLogger("trialradar.test_cap").error("Ingest message failed", exc_info=True)

    (line,) = capture
    fields = json.loads(line)
    assert len(line) < 64 * 1024
    assert fields["errorType"] == "HugeError"
    assert fields["errorMessage"].startswith("INSERT INTO trial_topics")
    assert fields["errorMessage"].endswith(" characters]")
    assert len(fields["errorMessage"]) < MAX_FIELD_CHARS + 100
    assert len(str(error)) > 250_000, "the exception itself is never modified"


def test_a_deep_stack_keeps_its_innermost_frames(capture: list[str]) -> None:
    """Alternating frames: Python collapses only identical repeated ones."""
    try:
        ping(900)
    except HugeError:
        logging.getLogger("trialradar.test_cap").exception("Failed")

    fields = json.loads(capture[0])
    assert sum(len(frame) for frame in fields["stackTrace"]) <= MAX_FIELD_CHARS
    assert 'raise HugeError("deep")' in fields["stackTrace"][-1]
    assert fields["errorMessage"].startswith("deep [stack trace: ")
    assert fields["errorMessage"].endswith(" outer frames dropped]")


def test_a_huge_message_is_truncated_with_a_marker(capture: list[str]) -> None:
    logging.getLogger("trialradar.test_cap").warning("IDs: %s", "NCT00000001," * 5_000)

    message = json.loads(capture[0])["message"]
    assert len(message) < MAX_FIELD_CHARS + 100
    assert message.endswith(f"of {len('IDs: ') + 12 * 5_000} characters]")


def test_ordinary_records_are_left_alone(capture: list[str]) -> None:
    try:
        raise HugeError("small")
    except HugeError:
        logging.getLogger("trialradar.test_cap").exception("Failed for %s", "D006073")

    fields = json.loads(capture[0])
    assert (fields["message"], fields["errorMessage"]) == ("Failed for D006073", "small")
    assert "raise HugeError" in fields["stackTrace"][-1]


def test_configuring_twice_caps_once() -> None:
    configure_logging()
    factory = logging.getLogRecordFactory()

    configure_logging()

    assert logging.getLogRecordFactory() is factory
