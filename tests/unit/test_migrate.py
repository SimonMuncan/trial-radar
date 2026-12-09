import asyncio

import pytest

from trialradar.db import migrate


def test_upgrade_runs_alembic_when_no_event_loop_is_running(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []
    monkeypatch.setattr(migrate.command, "upgrade", lambda _config, rev: calls.append(rev))

    migrate.upgrade("postgresql+asyncpg://u:p@localhost/db")

    assert calls == ["head"]


async def test_upgrade_inside_an_event_loop_fails_with_guidance() -> None:
    with pytest.raises(RuntimeError, match=r"asyncio\.to_thread"):
        migrate.upgrade("postgresql+asyncpg://u:p@localhost/db")


async def test_upgrade_works_from_async_code_through_a_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []
    monkeypatch.setattr(migrate.command, "upgrade", lambda _config, rev: calls.append(rev))

    await asyncio.to_thread(migrate.upgrade, "postgresql+asyncpg://u:p@localhost/db")

    assert calls == ["head"]


def test_database_url_password_with_percent_survives_config() -> None:
    url = "postgresql+asyncpg://app:p%40ss@localhost/app"

    assert migrate.alembic_config(url).get_main_option("sqlalchemy.url") == url
