"""Простой раннер SQL-миграций (без ORM).

Миграции лежат в каталоге ``migrations/`` в двух диалектах:
``*.sqlite.sql`` и ``*.postgres.sql``. Применённые версии фиксируются
в таблице ``schema_migrations``.
"""

import logging
from pathlib import Path

from app.db.database import Database
from app.utils import utc_now_iso

logger = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "migrations"


async def apply_migrations(db: Database) -> list[str]:
    await db.execute(
        "CREATE TABLE IF NOT EXISTS schema_migrations ("
        " version TEXT PRIMARY KEY, applied_at TEXT NOT NULL)"
    )
    suffix = ".postgres.sql" if db.kind == "postgres" else ".sqlite.sql"
    applied_rows = await db.fetchall("SELECT version FROM schema_migrations")
    applied = {row["version"] for row in applied_rows}
    newly_applied: list[str] = []
    for path in sorted(MIGRATIONS_DIR.glob(f"*{suffix}")):
        version = path.name[: -len(suffix)]
        if version in applied:
            continue
        await db.apply_migration(path.read_text(encoding="utf-8"), version, utc_now_iso())
        logger.info("Применена миграция %s", version)
        newly_applied.append(version)
    return newly_applied
