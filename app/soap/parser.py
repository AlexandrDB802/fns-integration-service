"""Разбор SOAP-ответов ФНС.

Парсинг namespace-agnostic: элементы ищутся по локальному имени,
поэтому ответ работает и с default-namespace, и с префиксами.
"""

import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from typing import Literal

from app.constants import (
    METHOD_GET_BIND_PARTNER_STATUS,
    METHOD_GET_MESSAGE,
    METHOD_SEND_MESSAGE,
    PROCESSING_STATUS_COMPLETED,
    PROCESSING_STATUS_FAILED,
    PROCESSING_STATUS_IN_PROGRESS,
    SOAP_STATUS_FAULT,
    SOAP_STATUS_MALFORMED,
    SOAP_STATUS_OK,
    SOAP_STATUS_PLATFORM_ERROR,
)


@dataclass
class SoapFault:
    code: str | None
    message: str

    def as_text(self) -> str:
        return f"SOAP Fault {self.code or ''}: {self.message}".strip()


@dataclass
class SendMessageResult:
    message_id: str | None = None
    fault: SoapFault | None = None


@dataclass
class SmzPlatformError:
    code: str
    message: str

    def as_text(self) -> str:
        return f"{self.code}: {self.message}"


@dataclass
class BindPartnerStatusResult:
    result: str | None = None
    inn: str | None = None
    permissions: list[str] = field(default_factory=list)
    processing_time: str | None = None
    fault: SoapFault | None = None


@dataclass
class GetMessageResult:
    processing_status: str | None = None
    application_id: str | None = None
    bind_status: BindPartnerStatusResult | None = None
    platform_error: SmzPlatformError | None = None
    fault: SoapFault | None = None


ExpectedMessage = Literal["bind", "status"]
ParsedResponse = SendMessageResult | GetMessageResult | BindPartnerStatusResult

_RESPONSE_NAMES = {
    METHOD_SEND_MESSAGE: "SendMessageResponse",
    METHOD_GET_MESSAGE: "GetMessageResponse",
    # В аудите различаем бизнес-операции, на проводе обе используют SendMessage.
    METHOD_GET_BIND_PARTNER_STATUS: "SendMessageResponse",
}


def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _payload(xml_text: str) -> ET.Element:
    # Данные читаем только из тела ответа, а не из одноимённых полей Header.
    root = ET.fromstring(xml_text)
    if _local_name(root.tag) != "Envelope":
        return root
    body = root.find("{*}Body")
    if body is None or len(body) != 1:
        raise ValueError("В Body ожидается один SOAP-ответ")
    return body[0]


def _text(element: ET.Element, path: str) -> str | None:
    return (element.findtext(path) or "").strip() or None


def extract_fault(root: ET.Element) -> SoapFault | None:
    if _local_name(root.tag) != "Fault":
        return None
    code: str | None = None
    message = ""
    for element in root.iter():
        local = _local_name(element.tag)
        text = (element.text or "").strip()
        if not text:
            continue
        if local in ("faultcode", "Value") and code is None:
            code = text
        elif local in ("faultstring", "Text"):
            message = text
    return SoapFault(code=code, message=message or "Unknown SOAP fault")


def parse_send_message_response(xml_text: str | ET.Element) -> SendMessageResult:
    root = _payload(xml_text) if isinstance(xml_text, str) else xml_text
    return SendMessageResult(message_id=_text(root, "{*}MessageId"), fault=extract_fault(root))


def parse_get_message_response(xml_text: str | ET.Element) -> GetMessageResult:
    root = _payload(xml_text) if isinstance(xml_text, str) else xml_text
    status = _text(root, "{*}ProcessingStatus")
    parsed = GetMessageResult(
        processing_status=status.upper() if status else None,
        fault=extract_fault(root),
    )
    if parsed.processing_status not in (PROCESSING_STATUS_COMPLETED, PROCESSING_STATUS_FAILED):
        return parsed

    messages = root.findall("{*}Message")
    if not messages:
        return parsed
    if len(messages) != 1 or len(messages[0]) != 1:
        raise ValueError("В Message ожидается один бизнес-ответ")
    payload = messages[0][0]
    name = _local_name(payload.tag)
    if name == "SmzPlatformError":
        code = _text(payload, "{*}Code")
        message = _text(payload, "{*}Message")
        if not code or not message:
            raise ValueError("В SmzPlatformError отсутствует Code или Message")
        parsed.platform_error = SmzPlatformError(code, message)
    elif name == "PostBindPartnerWithPhoneResponse":
        parsed.application_id = _text(payload, "{*}Id")
    elif name == "GetBindPartnerStatusResponse":
        parsed.bind_status = parse_bind_partner_status_response(payload)
    elif parsed.processing_status == PROCESSING_STATUS_COMPLETED:
        raise ValueError(f"Неизвестный ответ в Message: {name}")
    return parsed


def parse_bind_partner_status_response(xml_text: str | ET.Element) -> BindPartnerStatusResult:
    root = _payload(xml_text) if isinstance(xml_text, str) else xml_text
    result = _text(root, "{*}Result")
    return BindPartnerStatusResult(
        result=result.upper() if result else None,
        inn=_text(root, "{*}Inn"),
        permissions=[
            item.text.strip()
            for item in root.findall("{*}Permissions")
            if item.text and item.text.strip()
        ],
        processing_time=_text(root, "{*}ProcessingTime"),
        fault=extract_fault(root),
    )


def _check_status(field_name: str, status: str | None) -> str:
    if not status:
        raise ValueError(f"В ответе отсутствует {field_name}")
    if status not in (
        PROCESSING_STATUS_IN_PROGRESS,
        PROCESSING_STATUS_COMPLETED,
        PROCESSING_STATUS_FAILED,
    ):
        raise ValueError(f"Неизвестный {field_name}: {status}")
    return status


def _validated_status(parsed: ParsedResponse, expected_message: ExpectedMessage | None) -> str:
    if isinstance(parsed, SendMessageResult):
        if not parsed.message_id:
            raise ValueError("В ответе отсутствует MessageId")
        return SOAP_STATUS_OK

    if isinstance(parsed, GetMessageResult):
        processing = _check_status("ProcessingStatus", parsed.processing_status)
        if processing != PROCESSING_STATUS_COMPLETED:
            return processing
        if parsed.bind_status is None:
            if expected_message == "status":
                raise ValueError("Ожидался GetBindPartnerStatusResponse в Message")
            if not parsed.application_id:
                raise ValueError("ProcessingStatus=COMPLETED, но отсутствует Id заявки")
            return processing
        if expected_message == "bind":
            raise ValueError("Ожидался PostBindPartnerWithPhoneResponse в Message")
        parsed = parsed.bind_status

    result = _check_status("Result", parsed.result)
    if result == PROCESSING_STATUS_COMPLETED and not parsed.inn:
        raise ValueError("Result=COMPLETED, но отсутствует Inn")
    return result


def inspect_response(
    xml_text: str,
    method_name: str | None = None,
    *,
    expected_message: ExpectedMessage | None = None,
) -> tuple[ParsedResponse | None, str, str | None]:
    """Единый разбор и проверка ответа для аудита и перехода к следующему шагу."""
    try:
        root = _payload(xml_text)
        fault = extract_fault(root)
        if fault is not None:
            return None, SOAP_STATUS_FAULT, fault.as_text()
        name = _local_name(root.tag)
        if method_name is not None and name != _RESPONSE_NAMES.get(method_name):
            raise ValueError(f"Неожиданный ответ {name} на {method_name}")
        parsed: ParsedResponse
        if name == "SendMessageResponse":
            parsed = parse_send_message_response(root)
        elif name == "GetMessageResponse":
            parsed = parse_get_message_response(root)
            if parsed.platform_error:
                return parsed, SOAP_STATUS_PLATFORM_ERROR, parsed.platform_error.as_text()
        elif name == "GetBindPartnerStatusResponse":
            parsed = parse_bind_partner_status_response(root)
        else:
            raise ValueError(f"Неизвестный SOAP-ответ: {name}")
        return parsed, _validated_status(parsed, expected_message), None
    except (ET.ParseError, ValueError) as exc:
        return None, SOAP_STATUS_MALFORMED, f"Не удалось разобрать XML-ответ: {exc}"


def classify_soap_response(xml_text: str) -> tuple[str, str | None]:
    """Возвращает (soap_status, error_text) для аудит-лога."""
    _, status, error = inspect_response(xml_text)
    return status, error
