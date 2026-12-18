"""Формирование SOAP-конвертов вручную (без zeep).

Имена элементов и пространства имён — по XSD-схеме SMZ Partners Integration
(scheme-v0_35_190126.xsd) и примерам из ТЗ.
"""

from collections.abc import Sequence
from xml.sax.saxutils import escape

SOAP_ENV_NS = "http://schemas.xmlsoap.org/soap/envelope/"
CONSUMER_NS = (
    "urn://x-artefacts-gnivc-ru/inplat/servin/OpenApiAsyncMessageConsumerService/types/1.0"
)
PARTNER_NS = "urn://x-artefacts-gnivc-ru/ais3/SMZ/SmzPartnersIntegrationService/types/1.0"


def _esc(value: object) -> str:
    return escape(str(value), {'"': "&quot;"})


def _send_message(message_xml: str) -> str:
    """Обе операции SMZ передаются через один асинхронный транспорт."""
    return (
        f'<s:Envelope xmlns:s="{SOAP_ENV_NS}" xmlns:a="{CONSUMER_NS}"'
        f' xmlns:f="{PARTNER_NS}">'
        "<s:Body>"
        "<a:SendMessageRequest>"
        "<a:Message>"
        f"{message_xml}"
        "</a:Message>"
        "</a:SendMessageRequest>"
        "</s:Body>"
        "</s:Envelope>"
    )


def build_send_bind_request(phone: str, permissions: Sequence[str]) -> str:
    """SendMessageRequest с вложенным PostBindPartnerWithPhoneRequest."""
    permissions_xml = "".join(
        f"<f:Permissions>{_esc(permission)}</f:Permissions>" for permission in permissions
    )
    return _send_message(
        "<f:PostBindPartnerWithPhoneRequest>"
        f"<f:Phone>{_esc(phone)}</f:Phone>{permissions_xml}"
        "</f:PostBindPartnerWithPhoneRequest>"
    )


def build_get_message_request(message_id: str) -> str:
    """GetMessageRequest — поллинг результата обработки сообщения."""
    return (
        f'<s:Envelope xmlns:s="{SOAP_ENV_NS}" xmlns:a="{CONSUMER_NS}">'
        "<s:Body>"
        "<a:GetMessageRequest>"
        f"<a:MessageId>{_esc(message_id)}</a:MessageId>"
        "</a:GetMessageRequest>"
        "</s:Body>"
        "</s:Envelope>"
    )


def build_get_bind_partner_status_request(application_id: str) -> str:
    """В ответ придёт новый MessageId, а не сам статус заявки."""
    return _send_message(
        "<f:GetBindPartnerStatusRequest>"
        f"<f:Id>{_esc(application_id)}</f:Id>"
        "</f:GetBindPartnerStatusRequest>"
    )
