"""Проверки HTTP-контракта локального эмулятора без клиентского парсера."""

import xml.etree.ElementTree as ET

import httpx
import pytest

from app.soap.envelopes import (
    build_get_bind_partner_status_request,
    build_get_message_request,
    build_send_bind_request,
)
from tools.fake_fns import FakeFnsEmulator, create_app


async def test_direct_status_operation_returns_soap_client_fault():
    xml = (
        '<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" '
        'xmlns:f="urn://x-artefacts-gnivc-ru/ais3/SMZ/SmzPartnersIntegrationService/types/1.0">'
        "<s:Body><f:GetBindPartnerStatusRequest><f:Id>app-1</f:Id>"
        "</f:GetBindPartnerStatusRequest></s:Body></s:Envelope>"
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=create_app())) as client:
        response = await client.post("http://test/soap", content=xml)
    assert response.status_code == 500
    fault = ET.fromstring(response.content).find("{*}Body/{*}Fault")
    assert fault.findtext("faultcode") == "soap:Client"
    assert fault.findtext("faultstring") == "Неизвестная транспортная операция"


@pytest.mark.parametrize(
    ("xml", "expected_code"),
    [
        (build_send_bind_request("+79990000001", ["INCOME_LIST"]), "TAXPAYER_NOT_FOUND"),
        (build_get_bind_partner_status_request("unknown"), "ORDER_NOT_FOUND"),
    ],
)
async def test_platform_errors_arrive_in_completed_messages(xml, expected_code):
    app = create_app(FakeFnsEmulator(unregistered_phone="+79990000001"))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as c:
        sent = await c.post("/soap", content=xml)
        assert sent.status_code == 200
        mid = ET.fromstring(sent.content).findtext("{*}Body/{*}SendMessageResponse/{*}MessageId")
        assert mid
        received = await c.post("/soap", content=build_get_message_request(mid))
        assert received.status_code == 200
        result = ET.fromstring(received.content).find("{*}Body/{*}GetMessageResponse")
        assert result.findtext("{*}ProcessingStatus") == "COMPLETED"
        assert result.findtext("{*}Message/{*}SmzPlatformError/{*}Code") == expected_code


def test_repeated_get_returns_same_application_and_same_status_snapshot():
    emulator = FakeFnsEmulator(status_polls_to_complete=2)

    def send_and_read_twice(xml):
        response = ET.fromstring(emulator.handle(xml))
        mid = response.findtext("{*}Body/{*}SendMessageResponse/{*}MessageId")
        assert mid
        poll = build_get_message_request(mid)
        first = emulator.handle(poll)
        assert emulator.handle(poll) == first
        return ET.fromstring(first).find("{*}Body/{*}GetMessageResponse/{*}Message")[0]

    bind = send_and_read_twice(build_send_bind_request("+79990000002", ["INCOME_LIST"]))
    application_id = bind.findtext("{*}Id")
    assert application_id
    status_request = build_get_bind_partner_status_request(application_id)
    assert send_and_read_twice(status_request).findtext("{*}Result") == "IN_PROGRESS"
    assert send_and_read_twice(status_request).findtext("{*}Result") == "COMPLETED"
