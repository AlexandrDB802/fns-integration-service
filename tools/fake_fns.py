"""Мини-эмулятор SOAP-сервиса ФНС для локального прогона и тестов.

Запуск:  uvicorn tools.fake_fns:app --port 19191
Обе бизнес-операции передаются в SendMessageRequest. GetMessageRequest
возвращает результат именно запрошенного сообщения, в том числе при повторе.
Число опросов до COMPLETED настраивается env-переменными:
MESSAGE_POLLS_TO_COMPLETE, STATUS_POLLS_TO_COMPLETE.
"""

import os
import uuid
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from xml.sax.saxutils import escape

from fastapi import FastAPI, Request, Response

from app.soap.envelopes import CONSUMER_NS, PARTNER_NS, SOAP_ENV_NS


def _platform_error(code: str, message: str) -> str:
    return (
        f'<SmzPlatformError xmlns="{PARTNER_NS}"><Code>{escape(code)}</Code>'
        f"<Message>{escape(message)}</Message></SmzPlatformError>"
    )


class FakeFnsEmulator:
    """Имитация эмулятора ФНС: отвечает по примерам из ТЗ и XSD-схеме."""

    def __init__(
        self,
        message_polls_to_complete: int = 1,
        status_polls_to_complete: int = 2,
        inn: str = "123456789012",
        unregistered_phone: str | None = None,
    ) -> None:
        self.message_polls_to_complete = max(1, message_polls_to_complete)
        self.status_polls_to_complete = max(1, status_polls_to_complete)
        self.inn = inn
        self.unregistered_phone = unregistered_phone
        self._messages: dict[str, dict] = {}
        self._applications: dict[str, dict] = {}

    def handle(self, request_xml: str) -> str:
        return self.handle_http(request_xml)[1]

    def handle_http(self, request_xml: str) -> tuple[int, str]:
        try:
            root = ET.fromstring(request_xml)
            body = root.find(f"{{{SOAP_ENV_NS}}}Body")
            if body is None or len(body) != 1:
                raise ValueError("В Body должна быть одна транспортная операция")
            operation = body[0]
            if operation.tag == f"{{{CONSUMER_NS}}}SendMessageRequest":
                return 200, self._handle_send_message(operation)
            if operation.tag == f"{{{CONSUMER_NS}}}GetMessageRequest":
                return 200, self._handle_get_message(operation)
            raise ValueError("Неизвестная транспортная операция")
        except ET.ParseError:
            return 500, self._fault("soap:Client", "Некорректный XML запроса")
        except ValueError as exc:
            return 500, self._fault("soap:Client", str(exc))

    def _handle_send_message(self, root: ET.Element) -> str:
        message = root.find(f"{{{CONSUMER_NS}}}Message")
        if message is None or len(message) != 1:
            raise ValueError("В Message ожидается одна операция")
        request = message[0]
        if request.tag == f"{{{PARTNER_NS}}}PostBindPartnerWithPhoneRequest":
            payload = self._handle_bind(request)
        elif request.tag == f"{{{PARTNER_NS}}}GetBindPartnerStatusRequest":
            payload = self._handle_get_status(request)
        else:
            raise ValueError("Неизвестная бизнес-операция")
        message_id = str(uuid.uuid4())
        self._messages[message_id] = {"payload": payload, "polls": 0}
        return (
            '<?xml version="1.0" encoding="utf-8"?>'
            '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">'
            "<soap:Body>"
            f'<SendMessageResponse xmlns="{CONSUMER_NS}">'
            f"<MessageId>{message_id}</MessageId>"
            "</SendMessageResponse>"
            "</soap:Body>"
            "</soap:Envelope>"
        )

    def _handle_get_message(self, root: ET.Element) -> str:
        message_id = root.findtext(f"{{{CONSUMER_NS}}}MessageId", "").strip()
        message = self._messages.get(message_id)
        if message is None:
            raise ValueError(f"MessageId {message_id!r} не найден")
        message["polls"] += 1
        if message["polls"] < self.message_polls_to_complete:
            processing_status = "IN_PROGRESS"
            message_payload = ""
        else:
            processing_status = "COMPLETED"
            message_payload = f"<Message>{message['payload']}</Message>"
        return (
            '<?xml version="1.0" encoding="utf-8"?>'
            '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">'
            "<soap:Body>"
            f'<GetMessageResponse xmlns="{CONSUMER_NS}">'
            f"<ProcessingStatus>{processing_status}</ProcessingStatus>"
            f"{message_payload}"
            "</GetMessageResponse>"
            "</soap:Body>"
            "</soap:Envelope>"
        )

    def _handle_bind(self, root: ET.Element) -> str:
        phone = root.findtext(f"{{{PARTNER_NS}}}Phone", "").strip()
        permissions = [
            item.text.strip()
            for item in root.findall(f"{{{PARTNER_NS}}}Permissions")
            if item.text and item.text.strip()
        ]
        if not phone or not permissions:
            raise ValueError("PostBindPartnerWithPhoneRequest: обязательны Phone и Permissions")
        if phone == self.unregistered_phone:
            return _platform_error(
                "TAXPAYER_NOT_FOUND", "Самозанятый с таким телефоном не зарегистрирован"
            )
        application_id = str(uuid.uuid4())
        self._applications[application_id] = {"permissions": permissions, "polls": 0}
        return (
            f'<PostBindPartnerWithPhoneResponse xmlns="{PARTNER_NS}">'
            f"<Id>{application_id}</Id></PostBindPartnerWithPhoneResponse>"
        )

    def _handle_get_status(self, root: ET.Element) -> str:
        application_id = root.findtext(f"{{{PARTNER_NS}}}Id", "").strip()
        if not application_id:
            raise ValueError("GetBindPartnerStatusRequest: обязателен Id")
        application = self._applications.get(application_id)
        if application is None:
            return _platform_error("ORDER_NOT_FOUND", "Заявка на привязку не найдена")
        application["polls"] += 1
        if application["polls"] < self.status_polls_to_complete:
            inner = "<Result>IN_PROGRESS</Result>"
        else:
            permissions = "".join(
                f"<Permissions>{escape(p)}</Permissions>" for p in application["permissions"]
            )
            decided_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
            inner = (
                "<Result>COMPLETED</Result>"
                f"<Inn>{escape(self.inn)}</Inn>"
                f"{permissions}"
                f"<ProcessingTime>{decided_at}</ProcessingTime>"
            )
        return (
            f'<GetBindPartnerStatusResponse xmlns="{PARTNER_NS}">'
            f"{inner}"
            "</GetBindPartnerStatusResponse>"
        )

    @staticmethod
    def _fault(code: str, message: str) -> str:
        return (
            '<?xml version="1.0" encoding="utf-8"?>'
            '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">'
            "<soap:Body>"
            "<soap:Fault>"
            f"<faultcode>{code}</faultcode>"
            f"<faultstring>{escape(message)}</faultstring>"
            "</soap:Fault>"
            "</soap:Body>"
            "</soap:Envelope>"
        )


def create_app(emulator: FakeFnsEmulator | None = None) -> FastAPI:
    emulator = emulator or FakeFnsEmulator(
        message_polls_to_complete=int(os.getenv("MESSAGE_POLLS_TO_COMPLETE", "1")),
        status_polls_to_complete=int(os.getenv("STATUS_POLLS_TO_COMPLETE", "2")),
        inn=os.getenv("EMULATOR_INN", "123456789012"),
        unregistered_phone=os.getenv("UNREGISTERED_PHONE"),
    )
    app = FastAPI(title="Fake FNS SOAP emulator")

    @app.post("/soap")
    async def soap_endpoint(request: Request) -> Response:
        body = (await request.body()).decode("utf-8")
        status, xml = emulator.handle_http(body)
        return Response(content=xml, status_code=status, media_type="text/xml")

    app.state.emulator = emulator
    return app


app = create_app()
