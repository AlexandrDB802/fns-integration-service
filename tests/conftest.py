import os

import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.config import Settings
from app.main import create_app

# Если задан TEST_DATABASE_URL — тесты идут против PostgreSQL (проверка PG-ветки),
# иначе — против временной SQLite-базы в tmp_path.
TEST_DATABASE_URL = os.getenv("TEST_DATABASE_URL")


def make_settings(tmp_path, **overrides) -> Settings:
    defaults = {
        "database_url": TEST_DATABASE_URL or f"sqlite+aiosqlite:///{tmp_path / 'test.db'}",
        # локальный «мёртвый» адрес: тесты без respx не ходят в сеть
        "soap_url": "http://127.0.0.1:9/soap",
        "poll_shared_interval_seconds": 0.01,
        "app_status_interval_seconds": 0.02,
        "scanner_tick_seconds": 0.03,
        "queue_workers": 1,
        "max_attempts": 3,
        "retry_base_seconds": 0.01,
        "retry_max_seconds": 0.05,
    }
    defaults.update(overrides)
    return Settings(**defaults)


@pytest_asyncio.fixture
async def app(tmp_path):
    settings = make_settings(tmp_path)
    application = create_app(settings)
    async with application.router.lifespan_context(application):
        if TEST_DATABASE_URL:
            # PostgreSQL переиспользуется между тестами — чистим таблицы
            await application.state.db.execute("DELETE FROM integration_audit_log")
            await application.state.db.execute("DELETE FROM users")
        yield application


@pytest_asyncio.fixture
async def client(app):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as async_client:
        yield async_client
