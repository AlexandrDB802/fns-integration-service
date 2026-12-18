import xml.etree.ElementTree as ET

from app.soap.envelopes import (
    build_get_bind_partner_status_request,
    build_get_message_request,
    build_send_bind_request,
)
from app.soap.parser import (
    classify_soap_response,
    inspect_response,
    parse_bind_partner_status_response,
    parse_get_message_response,
    parse_send_message_response,
)

SEND_MESSAGE_RESPONSE = """<?xml version='1.0' encoding='utf-8'?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <SendMessageResponse xmlns="urn://x-artefacts-gnivc-ru/inplat/servin/OpenApiAsyncMessageConsumerService/types/1.0">
      <MessageId>1ac3163d-d884-4875-8254-5de214196a15</MessageId>
    </SendMessageResponse>
  </soap:Body>
</soap:Envelope>"""

GET_MESSAGE_RESPONSE = """<?xml version='1.0' encoding='utf-8'?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <GetMessageResponse xmlns="urn://x-artefacts-gnivc-ru/inplat/servin/OpenApiAsyncMessageConsumerService/types/1.0">
      <ProcessingStatus>COMPLETED</ProcessingStatus>
      <Message>
        <PostBindPartnerWithPhoneResponse xmlns="urn://x-artefacts-gnivc-ru/ais3/SMZ/SmzPartnersIntegrationService/types/1.0">
          <Id>728169d5-8865-4c07-bc74-37a9d8e1013e</Id>
        </PostBindPartnerWithPhoneResponse>
      </Message>
    </GetMessageResponse>
  </soap:Body>
</soap:Envelope>"""

BIND_STATUS_RESPONSE = """<?xml version="1.0" encoding="utf-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <GetBindPartnerStatusResponse xmlns="urn://x-artefacts-gnivc-ru/ais3/SMZ/SmzPartnersIntegrationService/types/1.0">
      <Result>COMPLETED</Result>
      <Inn>123456789012</Inn>
      <Permissions>INCOME_LIST</Permissions>
      <Permissions>TAX_PAYMENT</Permissions>
      <ProcessingTime>2026-12-01T10:00:00+03:00</ProcessingTime>
    </GetBindPartnerStatusResponse>
  </soap:Body>
</soap:Envelope>"""

FAULT_RESPONSE = """<?xml version="1.0" encoding="utf-8"?>
<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">
  <soap:Body>
    <soap:Fault>
      <faultcode>s:Client</faultcode>
      <faultstring>Заявка не найдена</faultstring>
    </soap:Fault>
  </soap:Body>
</soap:Envelope>"""


def test_build_send_bind_request_contains_fields_and_escapes():
    xml = build_send_bind_request("+79990000001", ["INCOME_LIST", "TAX_PAYMENT"])
    assert "<f:Phone>+79990000001</f:Phone>" in xml
    assert xml.count("<f:Permissions>") == 2
    assert "<f:Permissions>INCOME_LIST</f:Permissions>" in xml
    escaped = build_send_bind_request("+7999<>&", ["INCOME_LIST"])
    assert "<f:Phone>+7999&lt;&gt;&amp;</f:Phone>" in escaped


def test_build_get_message_request():
    xml = build_get_message_request("abc-123")
    assert "<a:MessageId>abc-123</a:MessageId>" in xml
    assert "GetMessageRequest" in xml


def test_build_get_bind_partner_status_request():
    xml = build_get_bind_partner_status_request("app-1<&")
    namespaces = {
        "s": "http://schemas.xmlsoap.org/soap/envelope/",
        "a": "urn://x-artefacts-gnivc-ru/inplat/servin/OpenApiAsyncMessageConsumerService/types/1.0",
        "f": "urn://x-artefacts-gnivc-ru/ais3/SMZ/SmzPartnersIntegrationService/types/1.0",
    }
    path = "s:Body/a:SendMessageRequest/a:Message/f:GetBindPartnerStatusRequest/f:Id"
    assert ET.fromstring(xml).findtext(path, namespaces=namespaces) == "app-1<&"
    assert "PostBindPartnerWithPhoneRequest" not in xml


def test_parse_send_message_response():
    result = parse_send_message_response(SEND_MESSAGE_RESPONSE)
    assert result.fault is None
    assert result.message_id == "1ac3163d-d884-4875-8254-5de214196a15"


def test_parse_get_message_response_completed():
    result = parse_get_message_response(GET_MESSAGE_RESPONSE)
    assert result.fault is None
    assert result.processing_status == "COMPLETED"
    assert result.application_id == "728169d5-8865-4c07-bc74-37a9d8e1013e"


def test_parse_bind_partner_status_response_completed():
    result = parse_bind_partner_status_response(BIND_STATUS_RESPONSE)
    assert result.fault is None
    assert result.result == "COMPLETED"
    assert result.inn == "123456789012"
    assert result.permissions == ["INCOME_LIST", "TAX_PAYMENT"]
    assert result.processing_time == "2026-12-01T10:00:00+03:00"


def test_parse_bind_partner_status_response_in_progress():
    xml = BIND_STATUS_RESPONSE.replace("<Result>COMPLETED</Result>", "<Result>IN_PROGRESS</Result>")
    result = parse_bind_partner_status_response(xml)
    assert result.result == "IN_PROGRESS"
    assert result.permissions == ["INCOME_LIST", "TAX_PAYMENT"]


def test_parse_fault():
    result = parse_send_message_response(FAULT_RESPONSE)
    assert result.fault is not None
    assert result.fault.code == "s:Client"
    assert "Заявка не найдена" in result.fault.message
    status, error = classify_soap_response(FAULT_RESPONSE)
    assert status == "SOAP_FAULT"
    assert "SOAP Fault" in error


def test_classify_soap_response_variants():
    assert classify_soap_response(SEND_MESSAGE_RESPONSE) == ("OK", None)
    assert classify_soap_response(GET_MESSAGE_RESPONSE)[0] == "COMPLETED"
    assert classify_soap_response(BIND_STATUS_RESPONSE)[0] == "COMPLETED"
    status, error = classify_soap_response("<not-xml")
    assert status == "MALFORMED_RESPONSE"
    assert "разобрать" in error


def test_rejects_wrong_response_for_method():
    parsed, status, error = inspect_response(GET_MESSAGE_RESPONSE, "GetBindPartnerStatusRequest")
    assert parsed is None
    assert status == "MALFORMED_RESPONSE"
    assert "GetMessageResponse" in error


def test_status_fields_must_come_from_body():
    xml = BIND_STATUS_RESPONSE.replace("<Inn>123456789012</Inn>", "").replace(
        "<soap:Body>", "<soap:Header><Inn>123456789012</Inn></soap:Header><soap:Body>"
    )
    parsed, status, error = inspect_response(xml)
    assert parsed is None
    assert status == "MALFORMED_RESPONSE"
    assert "Inn" in error


def test_get_message_distinguishes_processing_and_business_status():
    xml = (
        '<a:GetMessageResponse xmlns:a="urn:transport" xmlns:f="urn:business">'
        "<a:ProcessingStatus>COMPLETED</a:ProcessingStatus><a:Message>"
        "<f:GetBindPartnerStatusResponse><f:Result>IN_PROGRESS</f:Result>"
        "</f:GetBindPartnerStatusResponse></a:Message></a:GetMessageResponse>"
    )
    parsed, status, error = inspect_response(xml, "GetMessageRequest", expected_message="status")
    assert not error and status == "IN_PROGRESS"
    assert parsed.processing_status == "COMPLETED"
    assert parsed.bind_status.result == "IN_PROGRESS"
    assert parsed.application_id is None
    for reply, stage in [(xml, "bind"), (GET_MESSAGE_RESPONSE, "status")]:
        parsed, status, error = inspect_response(reply, "GetMessageRequest", expected_message=stage)
        assert parsed is None and status == "MALFORMED_RESPONSE" and error
