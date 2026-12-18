"""Rate-limiting: общий бакет поллинг-запросов.

По ТЗ: GetMessageRequest и GetBindPartnerStatusRequest суммарно —
не чаще 1 запроса в 5 секунд. Запросы не отклоняются: вызывающий
код ждёт освобождения слота.
"""

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager


class SharedPollRateLimiter:
    def __init__(self, interval_seconds: float, *, startup_guard: bool = False) -> None:
        self._interval = max(0.0, interval_seconds)
        self._lock = asyncio.Lock()
        # При перезапуске предыдущий процесс мог отправить запрос только что.
        self._next_allowed = time.monotonic() + self._interval if startup_guard else 0.0

    @asynccontextmanager
    async def poll_slot(self) -> AsyncIterator[float]:
        """Последовательно пропускает поллинг; интервал считаем от конца вызова.

        Между входом в слот и HTTP-отправкой возможны задержки (резерв в БД,
        запись аудита). Отсчёт при входе не гарантировал бы интервал на проводе.
        """
        started = time.monotonic()
        async with self._lock:
            while (delay := self._next_allowed - time.monotonic()) > 0:
                await asyncio.sleep(delay)
            try:
                yield time.monotonic() - started
            finally:
                self._next_allowed = time.monotonic() + self._interval

    async def acquire_poll_slot(self) -> float:
        """Ждёт разрешения на поллинг-запрос, возвращает время ожидания (сек)."""
        async with self.poll_slot() as waited:
            return waited
