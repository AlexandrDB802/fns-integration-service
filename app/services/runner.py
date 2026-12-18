"""Фоновый контур: асинхронная очередь, воркеры и сканнер «кому пора поллить».

Состояние сценариев хранится в БД (status + next_poll_at), поэтому рестарт
процесса не теряет незавершённые привязки — сканнер подхватит их сам.
"""

import asyncio
import logging
from functools import partial

from app.config import Settings
from app.db import repo
from app.db.database import Database
from app.queue.manager import QueueManager
from app.services.bind_service import BindService
from app.utils import utc_now_iso

logger = logging.getLogger(__name__)


def user_job_key(user_id: int) -> str:
    return f"user:{user_id}"


class TaskRunner:
    def __init__(
        self, db: Database, settings: Settings, bind_service: BindService
    ) -> None:
        self._db = db
        self._settings = settings
        self._bind_service = bind_service
        self.queue = QueueManager()
        self._tasks: list[asyncio.Task] = []

    def schedule_user(self, user_id: int) -> bool:
        return self.queue.submit(
            user_job_key(user_id),
            partial(self._bind_service.process_user_step, user_id),
        )

    async def start(self) -> None:
        for index in range(max(1, self._settings.queue_workers)):
            self._tasks.append(
                asyncio.create_task(
                    self.queue.worker(), name=f"queue-worker-{index}"
                )
            )
        self._tasks.append(
            asyncio.create_task(self._scanner_loop(), name="db-scanner")
        )

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

    async def _scanner_loop(self) -> None:
        while True:
            try:
                await self.scan_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Ошибка тика сканнера")
            await asyncio.sleep(self._settings.scanner_tick_seconds)

    async def scan_once(self) -> int:
        due_users = await repo.list_due_users(self._db, utc_now_iso())
        scheduled = 0
        for user in due_users:
            if self.schedule_user(user["id"]):
                scheduled += 1
        return scheduled
