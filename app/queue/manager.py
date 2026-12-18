"""Асинхронная очередь фоновых задач с дедупликацией."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

logger = logging.getLogger(__name__)


@dataclass
class Job:
    key: str
    factory: Callable[[], Awaitable[None]]


class QueueManager:
    """Очередь фоновых задач.

    Задача с тем же ключом, что уже находится в очереди или в работе,
    повторно не добавляется — защита от параллельной отправки дублей.
    """

    def __init__(self) -> None:
        self._queue: asyncio.Queue[Job] = asyncio.Queue()
        self._pending: set[str] = set()

    def is_pending(self, key: str) -> bool:
        return key in self._pending

    def submit(self, key: str, factory: Callable[[], Awaitable[None]]) -> bool:
        if key in self._pending:
            return False
        self._pending.add(key)
        self._queue.put_nowait(Job(key=key, factory=factory))
        return True

    def pending_count(self) -> int:
        return len(self._pending)

    def queue_size(self) -> int:
        return self._queue.qsize()

    async def worker(self) -> None:
        while True:
            job = await self._queue.get()
            try:
                await job.factory()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Фоновая задача %s завершилась с ошибкой", job.key)
            finally:
                self._pending.discard(job.key)
                self._queue.task_done()
