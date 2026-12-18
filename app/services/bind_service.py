"""Сценарий привязки НП НПД к Партнёру — state machine поверх БД.

Один вызов ``process_user_step`` исполняет ровно один шаг сценария:
- нет message_id -> SendMessageRequest (PostBindPartnerWithPhoneRequest);
- есть message_id, нет application_id -> поллинг GetMessageRequest;
- есть application_id, нет status_message_id -> SendMessageRequest (GetBindPartnerStatusRequest);
- есть status_message_id -> GetMessageRequest за результатом проверки статуса.
"""

from app.config import Settings
from app.constants import (
    METHOD_GET_BIND_PARTNER_STATUS,
    METHOD_GET_MESSAGE,
    METHOD_SEND_MESSAGE,
    PROCESSING_STATUS_FAILED,
    PROCESSING_STATUS_IN_PROGRESS,
    STATUS_COMPLETED,
    STATUS_FAILED,
    STATUS_IN_PROGRESS,
)
from app.db import repo
from app.db.database import Database
from app.queue.rate_limiter import SharedPollRateLimiter
from app.soap.client import SoapClient
from app.soap.envelopes import (
    build_get_bind_partner_status_request,
    build_get_message_request,
    build_send_bind_request,
)
from app.soap.parser import BindPartnerStatusResult, GetMessageResult, SendMessageResult
from app.utils import iso_in, utc_now_iso


class BindService:
    def __init__(
        self,
        db: Database,
        soap_client: SoapClient,
        rate_limiter: SharedPollRateLimiter,
        settings: Settings,
    ) -> None:
        self._db = db
        self._soap = soap_client
        self._limiter = rate_limiter
        self._settings = settings

    async def process_user_step(self, user_id: int) -> None:
        user = await repo.get_user(self._db, user_id)
        if user is None:
            return
        if user["status"] in (STATUS_COMPLETED, STATUS_FAILED):
            return
        # Пока задача ждала в очереди, срок мог измениться.
        if user["next_poll_at"] and user["next_poll_at"] > utc_now_iso():
            return
        if not user["message_id"]:
            await self._send_bind_request(user)
            return
        async with self._limiter.poll_slot():
            if user["application_id"] and not user["status_message_id"]:
                await self._send_status_request(user)
            else:
                await self._poll_message(user)

    # --- шаги сценария -------------------------------------------------

    async def _send_bind_request(self, user: dict) -> None:
        envelope = build_send_bind_request(user["phone"], user["permissions"])
        result = await self._soap.call(
            method_name=METHOD_SEND_MESSAGE,
            envelope_xml=envelope,
            related_user_id=user["id"],
        )
        if not result.ok:
            await self._schedule_retry(user, result.error_text or "Ошибка SOAP-вызова")
            return
        parsed = result.parsed
        assert isinstance(parsed, SendMessageResult)
        await repo.update_user(
            self._db,
            user["id"],
            status=STATUS_IN_PROGRESS,
            message_id=parsed.message_id,
            attempts=0,
            last_error=None,
            next_poll_at=utc_now_iso(),
        )

    async def _poll_message(self, user: dict) -> None:
        message_id = user["status_message_id"] or user["message_id"]
        result = await self._soap.call(
            method_name=METHOD_GET_MESSAGE,
            envelope_xml=build_get_message_request(message_id),
            related_user_id=user["id"],
            related_message_id=message_id,
            expected_message="status" if user["status_message_id"] else "bind",
        )
        parsed = result.parsed
        if (
            result.http_status == 200
            and isinstance(parsed, GetMessageResult)
            and parsed.platform_error
        ):
            await self._mark_failed(user, parsed.platform_error.as_text())
            return
        if not result.ok:
            await self._schedule_retry(user, result.error_text or "Ошибка SOAP-вызова")
            return
        assert isinstance(parsed, GetMessageResult)
        status = parsed.processing_status
        if status == PROCESSING_STATUS_FAILED:
            await self._mark_failed(
                user, "ФНС вернула ProcessingStatus=FAILED на GetMessageRequest"
            )
        elif status == PROCESSING_STATUS_IN_PROGRESS:
            # Ещё обрабатывается то же сообщение, новый Send здесь не нужен.
            await repo.update_user(
                self._db, user["id"], attempts=0, last_error=None, next_poll_at=utc_now_iso()
            )
        elif parsed.bind_status is not None:
            await self._apply_bind_status(user, parsed.bind_status)
        else:
            # Id заявки получен -> переходим к опросу статуса заявки
            await repo.update_user(
                self._db,
                user["id"],
                application_id=parsed.application_id,
                attempts=0,
                last_error=None,
                next_poll_at=utc_now_iso(),
            )

    async def _send_status_request(self, user: dict) -> None:
        # Резерв переживёт остановку воркера даже при потере ответа.
        if not await repo.reserve_status_poll(
            self._db,
            user["id"],
            user["application_id"],
            iso_in(self._settings.app_status_interval_seconds),
        ):
            return
        envelope = build_get_bind_partner_status_request(user["application_id"])
        result = await self._soap.call(
            method_name=METHOD_GET_BIND_PARTNER_STATUS,
            envelope_xml=envelope,
            related_user_id=user["id"],
            related_message_id=user["application_id"],
        )
        if not result.ok:
            await self._schedule_retry(user, result.error_text or "Ошибка SOAP-вызова")
            return
        parsed = result.parsed
        assert isinstance(parsed, SendMessageResult)
        # Лимит 5/час на создание проверок не блокирует чтение готового ответа.
        await repo.update_user(
            self._db,
            user["id"],
            status_message_id=parsed.message_id,
            next_status_at=iso_in(self._settings.app_status_interval_seconds),
            next_poll_at=utc_now_iso(),
            attempts=0,
            last_error=None,
        )

    async def _apply_bind_status(self, user: dict, parsed: BindPartnerStatusResult) -> None:
        result_status = parsed.result
        if result_status == STATUS_COMPLETED:
            await repo.update_user(
                self._db,
                user["id"],
                status=STATUS_COMPLETED,
                inn=parsed.inn,
                permissions=parsed.permissions,  # нет элементов Permissions → нет выданных прав
                status_message_id=None,
                next_status_at=None,
                attempts=0,
                last_error=None,
                next_poll_at=None,
            )
        elif result_status == STATUS_FAILED:
            await self._mark_failed(user, "ФНС вернула Result=FAILED (заявка отклонена)")
        elif result_status == STATUS_IN_PROGRESS:
            # Сообщение завершено, но заявка ещё рассматривается. Следующий
            # Send привязан ко времени предыдущего Send, не к последнему Get.
            await repo.update_user(
                self._db,
                user["id"],
                attempts=0,
                last_error=None,
                status_message_id=None,
                next_poll_at=user["next_status_at"],
            )

    # --- вспомогательные -----------------------------------------------

    async def _mark_failed(self, user: dict, error_text: str, *, attempts: int = 0) -> None:
        await repo.update_user(
            self._db,
            user["id"],
            status=STATUS_FAILED,
            attempts=attempts,
            status_message_id=None,
            next_status_at=None,
            last_error=error_text,
            next_poll_at=None,
        )

    async def _schedule_retry(self, user: dict, error_text: str) -> None:
        attempts = int(user["attempts"] or 0) + 1
        if attempts >= self._settings.max_attempts:
            await self._mark_failed(
                user,
                f"Превышено число попыток ({attempts}): {error_text}",
                attempts=attempts,
            )
            return
        delay = min(
            self._settings.retry_max_seconds,
            self._settings.retry_base_seconds * (2 ** (attempts - 1)),
        )
        if user["application_id"] and not user["status_message_id"]:
            # Только отправка нового запроса статуса расходует лимит 5/час.
            delay = max(delay, self._settings.app_status_interval_seconds)
        await repo.update_user(
            self._db,
            user["id"],
            attempts=attempts,
            last_error=error_text,
            next_poll_at=iso_in(delay),
        )
