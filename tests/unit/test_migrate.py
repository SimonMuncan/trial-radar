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


async def test_seed_inside_an_event_loop_fails_with_guidance() -> None:
    with pytest.raises(RuntimeError, match=r"asyncio\.to_thread\(seed\)"):
        migrate.seed("postgresql+asyncpg://u:p@localhost/db")


@pytest.mark.parametrize(
    ("argv", "expected"),
    [
        (["upgrade"], ["upgrade head", "seed"]),
        (["upgrade", "head"], ["upgrade head", "seed"]),
        # An intermediate revision may predate the areas table.
        (["upgrade", "011bd1730a07"], ["upgrade 011bd1730a07"]),
        (["seed"], ["seed"]),
    ],
)
def test_cli_seeds_only_after_an_upgrade_to_head(
    monkeypatch: pytest.MonkeyPatch, argv: list[str], expected: list[str]
) -> None:
    calls: list[str] = []
    monkeypatch.setattr(
        migrate.command, "upgrade", lambda _config, rev: calls.append(f"upgrade {rev}")
    )

    def fake_seed() -> int:
        calls.append("seed")
        return 1

    monkeypatch.setattr(migrate, "seed", fake_seed)

    migrate.main(argv)

    assert calls == expected
