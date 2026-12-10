import logging
from collections.abc import Iterator

import pytest

from trialradar.logs import QUIET_LOGGERS, configure_logging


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
