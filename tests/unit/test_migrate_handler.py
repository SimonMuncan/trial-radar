from pathlib import Path

import pytest

from trialradar.db import migrate
from trialradar.handlers import migrate as migrate_handler


def test_handler_upgrades_then_seeds_and_reports_both(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    monkeypatch.setattr(migrate_handler, "upgrade", lambda: calls.append("upgrade"))

    def fake_seed() -> int:
        calls.append("seed")
        return 1

    monkeypatch.setattr(migrate_handler, "seed", fake_seed)

    result = migrate_handler.handler({}, None)

    assert calls == ["upgrade", "seed"]
    assert result == {"status": "ok", "revision": migrate.head_revision(), "bundles_seeded": 1}


def test_handler_propagates_a_failed_migration(monkeypatch: pytest.MonkeyPatch) -> None:
    def failing_upgrade() -> None:
        raise RuntimeError("relation already exists")

    seeded: list[str] = []
    monkeypatch.setattr(migrate_handler, "upgrade", failing_upgrade)
    monkeypatch.setattr(migrate_handler, "seed", lambda: seeded.append("seed") or 0)

    with pytest.raises(RuntimeError, match="relation already exists"):
        migrate_handler.handler({}, None)
    assert seeded == [], "no seed on a schema that failed to migrate"


def test_head_revision_is_one_of_the_shipped_migrations() -> None:
    versions = Path(migrate.__file__).parents[1] / "migrations" / "versions"
    head = migrate.head_revision()

    assert head is not None
    assert any(head in path.name for path in versions.glob("*.py"))
