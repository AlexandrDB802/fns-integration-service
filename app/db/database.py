"""Тонкая обёртка над драйверами БД. Все запросы — на чистом SQL.

Запросы пишутся с плейсхолдерами ``?``; для PostgreSQL они автоматически
преобразуются в ``$1, $2, ...``.
"""

from collections.abc import Sequence
from typing import Any


class Database:
    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._kind = (
            "postgres"
            if dsn.startswith(("postgres://", "postgresql://", "postgresql+asyncpg://"))
            else "sqlite"
        )
        self._conn: Any = None  # aiosqlite.Connection
        self._pool: Any = None  # asyncpg.Pool

    @property
    def kind(self) -> str:
        return self._kind

    async def connect(self) -> None:
        if self._kind == "sqlite":
            import aiosqlite

            path = self._dsn.split(":///", 1)[-1] if ":///" in self._dsn else self._dsn
            # Один SQL-запрос — одна транзакция. Не делаем общий commit(), пока
            # другая корутина ещё выбирает строки из INSERT/UPDATE ... RETURNING.
            self._conn = await aiosqlite.connect(path, isolation_level=None)
            self._conn.row_factory = aiosqlite.Row
            await self._conn.execute("PRAGMA foreign_keys = ON")
        else:
            import asyncpg

            dsn = self._dsn.replace("postgresql+asyncpg://", "postgresql://")
            self._pool = await asyncpg.create_pool(dsn=dsn)

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    @staticmethod
    def _pg_sql(sql: str) -> str:
        parts = sql.split("?")
        if len(parts) == 1:
            return sql
        out = [parts[0]]
        for index, chunk in enumerate(parts[1:], start=1):
            out.append(f"${index}")
            out.append(chunk)
        return "".join(out)

    async def execute(self, sql: str, params: Sequence[Any] = ()) -> None:
        if self._kind == "sqlite":
            await self._conn.execute(sql, params)
        else:
            async with self._pool.acquire() as conn:
                await conn.execute(self._pg_sql(sql), *params)

    async def apply_migration(self, script: str, version: str, applied_at: str) -> None:
        """Не оставляем частично применённый ALTER TABLE без записи о версии."""
        record = "INSERT INTO schema_migrations (version, applied_at) VALUES (?, ?)"
        if self._kind == "sqlite":
            # executescript может закрыть текущую транзакцию, поэтому BEGIN внутри него.
            try:
                await self._conn.executescript("BEGIN IMMEDIATE;\n" + script)
                await self._conn.execute(record, (version, applied_at))
                await self._conn.commit()
            except BaseException:
                await self._conn.rollback()
                raise
        else:
            async with self._pool.acquire() as conn, conn.transaction():
                await conn.execute(script)
                await conn.execute(self._pg_sql(record), version, applied_at)

    async def fetchone(self, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        if self._kind == "sqlite":
            # Запросы здесь ограничены одной строкой (PK, LIMIT 1 или RETURNING).
            # execute_fetchall выполняет SQL и забирает результат за один вызов
            # рабочего потока aiosqlite, не оставляя незавершённый RETURNING.
            rows = await self._conn.execute_fetchall(sql, params)
            return dict(rows[0]) if rows else None
        async with self._pool.acquire() as conn:
            row = await conn.fetchrow(self._pg_sql(sql), *params)
            return dict(row) if row is not None else None

    async def fetchall(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        if self._kind == "sqlite":
            rows = await self._conn.execute_fetchall(sql, params)
            return [dict(row) for row in rows]
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(self._pg_sql(sql), *params)
            return [dict(row) for row in rows]
