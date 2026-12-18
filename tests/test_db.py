import asyncio
import sqlite3

import pytest

from app.db import repo
from app.db.database import Database
from app.db.migrations import MIGRATIONS_DIR, apply_migrations
from app.utils import iso_in, utc_now_iso


async def test_only_one_concurrent_status_reservation_succeeds(app):
    await app.state.runner.stop()
    db = app.state.db
    uid = await repo.create_user(
        db, fio="Иванов Иван", inn=None, phone="+79990000001", permissions=["INCOME_LIST"]
    )
    await repo.update_user(db, uid, status="IN_PROGRESS", message_id="msg", application_id="app-1")
    deadline = iso_in(720)

    results = await asyncio.gather(
        repo.reserve_status_poll(db, uid, "app-1", deadline),
        repo.reserve_status_poll(db, uid, "app-1", deadline),
    )

    assert sorted(results) == [False, True]
    user = await repo.get_user(db, uid)
    assert user["next_poll_at"] == user["next_status_at"] == deadline
    # Ранний тик не может обойти лимит, даже если next_poll_at был изменён.
    await repo.update_user(db, uid, next_poll_at=utc_now_iso())
    assert not await repo.list_due_users(db, utc_now_iso())
    assert not await repo.reserve_status_poll(db, uid, "app-1", deadline)
    await repo.update_user(db, uid, status_message_id="status-msg")
    assert [u["id"] for u in await repo.list_due_users(db, utc_now_iso())] == [uid]
    await repo.update_user(db, uid, next_status_at=iso_in(-1))
    assert not await repo.reserve_status_poll(db, uid, "app-1", deadline)


async def test_upgrade_001_preserves_active_order_and_deadline(tmp_path):
    db = Database(str(tmp_path / "old.db"))
    await db.connect()
    try:
        await db.execute(
            "CREATE TABLE schema_migrations (version TEXT PRIMARY KEY, applied_at TEXT)"
        )
        await db.apply_migration(
            (MIGRATIONS_DIR / "001_init.sqlite.sql").read_text(), "001_init", utc_now_iso()
        )
        uid = await repo.create_user(
            db, fio="Тест", inn=None, phone="+79990000001", permissions=["INCOME_LIST"]
        )
        deadline = iso_in(720)
        await repo.update_user(
            db,
            uid,
            status="IN_PROGRESS",
            message_id="m1",
            application_id="a1",
            next_poll_at=deadline,
        )
        assert await apply_migrations(db) == ["002_async_status"]
        assert await apply_migrations(db) == []
        user = await repo.get_user(db, uid)
        assert user["next_poll_at"] == user["next_status_at"] == deadline
        assert user["message_id"] == "m1" and user["application_id"] == "a1"
        assert user["status_message_id"] is None
        assert not await repo.list_due_users(db, utc_now_iso())
    finally:
        await db.close()


async def test_failed_sqlite_migration_rolls_back_schema_and_version(tmp_path):
    db = Database(str(tmp_path / "rollback.db"))
    await db.connect()
    try:
        await apply_migrations(db)
        change = "ALTER TABLE users ADD COLUMN test_column TEXT;"
        with pytest.raises(sqlite3.OperationalError):
            await db.apply_migration(change + change, "003_test", utc_now_iso())
        assert await db.fetchone("SELECT * FROM schema_migrations WHERE version='003_test'") is None
        assert "test_column" not in {
            r["name"] for r in await db.fetchall("PRAGMA table_info(users)")
        }
    finally:
        await db.close()


async def test_sqlite_concurrent_updates_and_inserts_are_committed(tmp_path):
    path = str(tmp_path / "concurrent.db")
    db = Database(path)
    await db.connect()

    async def create():
        return await repo.create_user(
            db, fio="Иванов Иван", inn=None, phone="+79990000001", permissions=["INCOME_LIST"]
        )

    try:
        await apply_migrations(db)
        uid = await create()
        await asyncio.gather(
            *(create() if i % 2 else repo.update_user(db, uid, attempts=i) for i in range(32))
        )
    finally:
        await db.close()

    await db.connect()
    try:
        assert (await db.fetchone("SELECT count(*) AS n FROM users"))["n"] == 17
        assert (await repo.get_user(db, uid))["attempts"] == 30
    finally:
        await db.close()
