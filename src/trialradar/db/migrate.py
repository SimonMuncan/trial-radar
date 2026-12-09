"""Alembic, configured in code.

The migration scripts ship inside the package (trialradar/migrations), so the
Lambda image contains them without an alembic.ini. The database URL comes from
the application settings unless a caller passes one (integration tests).

Local entry points: `make migrate` and `make migration MSG="..."`, which run
`python -m trialradar.db.migrate`. On AWS a migrate Lambda will call upgrade()
(see docs/architecture.md, Database migrations).
"""

import argparse
import asyncio
import logging

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory

SCRIPT_LOCATION = "trialradar:migrations"


def alembic_config(database_url: str | None = None) -> Config:
    config = Config()
    config.set_main_option("script_location", SCRIPT_LOCATION)
    config.set_main_option("file_template", "%%(year)d%%(month).2d%%(day).2d_%%(rev)s_%%(slug)s")
    config.set_main_option("timezone", "UTC")
    if database_url is not None:
        # ConfigParser treats % as interpolation; escape it in passwords.
        config.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))
    return config


def upgrade(database_url: str | None = None, revision: str = "head") -> None:
    """Apply migrations. Synchronous: the Alembic environment runs its own event
    loop (asyncio.run), so from async code call it as
    `await asyncio.to_thread(upgrade)`."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        command.upgrade(alembic_config(database_url), revision)
        return
    raise RuntimeError(
        "upgrade() cannot run inside an event loop; use `await asyncio.to_thread(upgrade)`"
    )


def head_revision() -> str | None:
    """The newest revision shipped in the package (what upgrade() moves to)."""
    return ScriptDirectory.from_config(alembic_config()).get_current_head()


def _with_ruff_format(config: Config) -> Config:
    """Format generated revision files; only needed when developing locally."""
    config.set_section_option("post_write_hooks", "hooks", "ruff_format")
    config.set_section_option("post_write_hooks", "ruff_format.type", "exec")
    config.set_section_option("post_write_hooks", "ruff_format.executable", "ruff")
    config.set_section_option(
        "post_write_hooks", "ruff_format.options", "format REVISION_SCRIPT_FILENAME"
    )
    return config


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="python -m trialradar.db.migrate")
    commands = parser.add_subparsers(dest="command", required=True)
    up = commands.add_parser("upgrade", help="apply migrations (default: head)")
    up.add_argument("revision", nargs="?", default="head")
    down = commands.add_parser("downgrade", help="revert to a revision, e.g. -1 or base")
    down.add_argument("revision")
    new = commands.add_parser("revision", help="autogenerate a revision from model changes")
    new.add_argument("-m", "--message", required=True)
    commands.add_parser("current", help="show the applied revision")
    commands.add_parser("check", help="fail if models and migrations differ")
    args = parser.parse_args(argv)

    logging.basicConfig(format="%(levelname)-5.5s [%(name)s] %(message)s", level=logging.WARNING)
    logging.getLogger("alembic").setLevel(logging.INFO)

    config = alembic_config()
    match args.command:
        case "upgrade":
            command.upgrade(config, args.revision)
        case "downgrade":
            command.downgrade(config, args.revision)
        case "revision":
            command.revision(_with_ruff_format(config), message=args.message, autogenerate=True)
        case "current":
            command.current(config)
        case "check":
            command.check(config)


if __name__ == "__main__":
    main()
