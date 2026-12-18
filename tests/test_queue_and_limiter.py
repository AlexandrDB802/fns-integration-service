import asyncio
import time

from app.queue.manager import QueueManager
from app.queue.rate_limiter import SharedPollRateLimiter


async def test_rate_limiter_enforces_spacing():
    limiter = SharedPollRateLimiter(interval_seconds=0.05)
    started = time.monotonic()
    for _ in range(3):
        await limiter.acquire_poll_slot()
    elapsed = time.monotonic() - started
    # между тремя слотами минимум 2 интервала по 0.05 c
    assert elapsed >= 0.09


async def test_rate_limiter_first_slot_is_immediate():
    limiter = SharedPollRateLimiter(interval_seconds=5.0)
    started = time.monotonic()
    await limiter.acquire_poll_slot()
    assert time.monotonic() - started < 0.5


async def test_queue_manager_deduplicates_pending_keys():
    manager = QueueManager()
    executed = []

    async def job():
        executed.append(1)

    assert manager.submit("user:1", job) is True
    assert manager.submit("user:1", job) is False  # дубль не ставится
    assert manager.is_pending("user:1")

    worker = asyncio.create_task(manager.worker())
    try:
        await asyncio.sleep(0.05)
        assert executed == [1]
        assert not manager.is_pending("user:1")
        # после выполнения ключ можно ставить снова
        assert manager.submit("user:1", job) is True
        await asyncio.sleep(0.05)
        assert executed == [1, 1]
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)


async def test_queue_manager_survives_job_exception():
    manager = QueueManager()
    executed = []

    async def failing():
        raise RuntimeError("boom")

    async def ok():
        executed.append("ok")

    worker = asyncio.create_task(manager.worker())
    try:
        manager.submit("k1", failing)
        manager.submit("k2", ok)
        await asyncio.sleep(0.05)
        assert executed == ["ok"]
        assert not manager.is_pending("k1")
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
