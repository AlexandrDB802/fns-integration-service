"""SOAP-клиент: httpx, ручной XML, таймауты, полный аудит каждого запроса и ответа."""

from dataclasses import dataclass

import httpx

from app.config import Settings
from app.constants import DIRECTION_INCOMING, DIRECTION_OUTGOING
from app.services.audit import AuditService
from app.soap.parser import ExpectedMessage, ParsedResponse, SendMessageResult, inspect_response


@dataclass
class SoapCallResult:
    ok: bool
    xml: str
    http_status: int | None
    error_text: str | None
    parsed: ParsedResponse | None = None


class SoapClient:
    def __init__(self, settings: Settings, audit: AuditService) -> None:
        self._settings = settings
        self._audit = audit
        self._client: httpx.AsyncClient | None = None

    async def start(self) -> None:
        # keepalive_expiry=1 c: не переиспользуем соединения, простоявшие дольше секунды.
        # Серверы (uvicorn и т.п.) закрывают idle keep-alive через ~5 с — ровно столько
        # длится общий интервал поллинга, и без этого возникает гонка (ReadError на повторе).
        self._client = httpx.AsyncClient(
            timeout=self._settings.soap_timeout_seconds,
            limits=httpx.Limits(keepalive_expiry=1.0),
        )

    async def stop(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def call(
        self,
        *,
        method_name: str,
        envelope_xml: str,
        related_user_id: int | None,
        related_message_id: str | None = None,
        expected_message: ExpectedMessage | None = None,
    ) -> SoapCallResult:
        assert self._client is not None, "SoapClient не запущен (вызовите start())"

        await self._audit.log(
            direction=DIRECTION_OUTGOING,
            method_name=method_name,
            payload=envelope_xml,
            related_user_id=related_user_id,
            related_message_id=related_message_id,
        )

        try:
            response = await self._client.post(
                self._settings.soap_url,
                content=envelope_xml.encode("utf-8"),
                headers={"Content-Type": "text/xml; charset=utf-8"},
            )
        except httpx.HTTPError as exc:
            error_text = f"{type(exc).__name__}: {exc}"
            await self._audit.log(
                direction=DIRECTION_INCOMING,
                method_name=method_name,
                payload="",
                related_user_id=related_user_id,
                related_message_id=related_message_id,
                error_text=error_text,
            )
            return SoapCallResult(ok=False, xml="", http_status=None, error_text=error_text)

        body = response.text
        soap_status: str | None = None
        parse_error: str | None = None
        parsed = None
        if body.strip():
            parsed, soap_status, parse_error = inspect_response(
                body, method_name, expected_message=expected_message
            )
            if isinstance(parsed, SendMessageResult) and parsed.message_id:
                related_message_id = parsed.message_id
        error_text = parse_error
        if response.status_code != 200:
            http_part = f"HTTP {response.status_code}"
            error_text = f"{http_part}; {parse_error}" if parse_error else http_part
        elif not body.strip():
            error_text = "Пустой ответ сервера"

        await self._audit.log(
            direction=DIRECTION_INCOMING,
            method_name=method_name,
            payload=body,
            related_user_id=related_user_id,
            related_message_id=related_message_id,
            http_status=response.status_code,
            soap_status=soap_status,
            error_text=error_text,
        )
        ok = response.status_code == 200 and error_text is None
        return SoapCallResult(
            ok=ok,
            xml=body,
            http_status=response.status_code,
            error_text=error_text,
            parsed=parsed,
        )
