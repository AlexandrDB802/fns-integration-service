"""Точка входа сервиса: FastAPI + фоновый контур (очередь, воркеры, сканнер)."""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.router import router
from app.config import Settings, get_settings
from app.db.database import Database
from app.db.migrations import apply_migrations
from app.queue.rate_limiter import SharedPollRateLimiter
from app.services.audit import AuditService
from app.services.bind_service import BindService
from app.services.runner import TaskRunner
from app.soap.client import SoapClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        db = Database(settings.database_url)
        await db.connect()
        await apply_migrations(db)

        audit = AuditService(db)
        soap_client = SoapClient(settings, audit)
        await soap_client.start()
        rate_limiter = SharedPollRateLimiter(
            settings.poll_shared_interval_seconds, startup_guard=True
        )
        bind_service = BindService(db, soap_client, rate_limiter, settings)
        runner = TaskRunner(db, settings, bind_service)
        await runner.start()

        app.state.settings = settings
        app.state.db = db
        app.state.runner = runner
        try:
            yield
        finally:
            await runner.stop()
            await soap_client.stop()
            await db.close()

    app = FastAPI(title=settings.app_name, version="0.1.0", lifespan=lifespan)
    app.include_router(router)
    return app


app = create_app()
