"""Интеграционные тесты полного сценария с моком SOAP (respx + мини-эмулятор)."""

from pathlib import Path

import httpx
import pytest
import respx

from app.db import repo
from tests.utils import wait_for_status
from tools.fake_fns import FakeFnsEmulator

SOAP_URL = "http://127.0.0.1:9/soap"


def _emulator_handler(emulator: FakeFnsEmulator):
    def handler(request: httpx.Request) -> httpx.Response:
        status, xml = emulator.handle_http(request.content.decode("utf-8"))
        return httpx.Response(status, text=xml)

    return handler


@respx.mock
async def test_full_bind_scenario_success(app, client):
    emulator = FakeFnsEmulator(
        message_polls_to_complete=1, status_polls_to_complete=1, inn="123456789012"
    )
    route = respx.post(SOAP_URL).mock(side_effect=_emulator_handler(emulator))

    response = await client.post(
        "/api/users/bind",
        json={
            "fio": "Иванов Иван Иванович",
            "phone": "+79990000001",
            "permissions": ["INCOME_LIST", "PAYMENT_INFORMATION"],
        },
    )
    assert response.status_code == 202
    user_id = response.json()["id"]

    user = await wait_for_status(app, user_id, {"COMPLETED"})
    assert user["inn"] == "123456789012"
    assert user["permissions"] == ["INCOME_LIST", "PAYMENT_INFORMATION"]
    assert user["message_id"]
    assert user["application_id"]
    assert user["last_error"] is None

    # GET по подтверждённому ИНН отдаёт пользователя
    got = await client.get(f"/api/users/{user['inn']}")
    assert got.status_code == 200
    assert got.json()["id"] == user_id
    assert got.json()["status"] == "COMPLETED"

    # Два разных асинхронных сообщения, у каждого Send и Get.
    entries = await repo.get_audit_entries_for_user(app.state.db, user_id)
    methods = [(entry["direction"], entry["method_name"]) for entry in entries]
    assert methods == [
        ("OUTGOING", "SendMessageRequest"),
        ("INCOMING", "SendMessageRequest"),
        ("OUTGOING", "GetMessageRequest"),
        ("INCOMING", "GetMessageRequest"),
        ("OUTGOING", "GetBindPartnerStatusRequest"),
        ("INCOMING", "GetBindPartnerStatusRequest"),
        ("OUTGOING", "GetMessageRequest"),
        ("INCOMING", "GetMessageRequest"),
    ]
    assert [e["payload"] for e in entries] == [
        body for call in route.calls for body in (call.request.content.decode(), call.response.text)
    ]
    assert entries[1]["soap_status"] == "OK"
    assert entries[1]["http_status"] == 200
    assert entries[5]["soap_status"] == "OK"
    assert entries[7]["soap_status"] == "COMPLETED"
    status_msg = entries[5]["related_message_id"]
    assert status_msg and status_msg not in (user["message_id"], user["application_id"])
    assert "SendMessageRequest" in entries[4]["payload"]
    assert "GetBindPartnerStatusRequest" in entries[4]["payload"]
    assert user["application_id"] in entries[4]["payload"]
    assert status_msg in entries[6]["payload"]
    assert "GetBindPartnerStatusResponse" in entries[7]["payload"]
    # MessageId / Id заявки фигурируют в связанных записях аудита
    assert [entry["related_message_id"] for entry in entries] == [
        None,
        user["message_id"],
        user["message_id"],
        user["message_id"],
        user["application_id"],
        status_msg,
        status_msg,
        status_msg,
    ]


@respx.mock
async def test_polling_multiple_in_progress_responses(app, client):
    emulator = FakeFnsEmulator(message_polls_to_complete=2, status_polls_to_complete=2)
    respx.post(SOAP_URL).mock(side_effect=_emulator_handler(emulator))

    response = await client.post(
        "/api/users/bind",
        json={
            "fio": "Кузнецов Кузьма",
            "phone": "+79990000004",
            "permissions": ["INCOME_LIST"],
        },
    )
    user_id = response.json()["id"]
    user = await wait_for_status(app, user_id, {"COMPLETED"})
    assert user["status"] == "COMPLETED"

    entries = await repo.get_audit_entries_for_user(app.state.db, user_id)
    get_message_calls = [
        entry
        for entry in entries
        if entry["method_name"] == "GetMessageRequest" and entry["direction"] == "OUTGOING"
    ]
    status_calls = [
        entry
        for entry in entries
        if entry["method_name"] == "GetBindPartnerStatusRequest"
        and entry["direction"] == "OUTGOING"
    ]
    assert len(status_calls) == 2
    # Два GetMessage на привязку и по два на каждую проверку статуса.
    assert len(get_message_calls) == 6
    ids = [e["related_message_id"] for e in get_message_calls]
    assert ids[0] == user["message_id"]
    assert ids[::2] == ids[1::2]
    assert len(set(ids)) == 3
    assert all(e["related_message_id"] == user["application_id"] for e in status_calls)


@respx.mock
async def test_retry_after_http_error_then_success(app, client):
    emulator = FakeFnsEmulator(message_polls_to_complete=1, status_polls_to_complete=1)
    state = {"failed_once": False}

    def handler(request: httpx.Request) -> httpx.Response:
        if not state["failed_once"]:
            state["failed_once"] = True
            return httpx.Response(500, text="internal error")
        return httpx.Response(200, text=emulator.handle(request.content.decode("utf-8")))

    respx.post(SOAP_URL).mock(side_effect=handler)

    response = await client.post(
        "/api/users/bind",
        json={
            "fio": "Петров Пётр",
            "phone": "+79990000002",
            "permissions": ["INCOME_LIST"],
        },
    )
    user_id = response.json()["id"]
    user = await wait_for_status(app, user_id, {"COMPLETED"})
    assert user["status"] == "COMPLETED"

    entries = await repo.get_audit_entries_for_user(app.state.db, user_id)
    errors = [entry for entry in entries if entry["error_text"]]
    assert errors, "Ошибка HTTP 500 должна попасть в аудит-лог"
    assert any("HTTP 500" in entry["error_text"] for entry in errors)
    assert any(entry["http_status"] == 500 for entry in entries)


@respx.mock
async def test_soap_fault_exhausts_attempts_and_fails(app, client):
    fault_xml = (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">'
        "<soap:Body><soap:Fault><faultcode>s:Server</faultcode>"
        "<faultstring>Тестовая ошибка</faultstring></soap:Fault></soap:Body>"
        "</soap:Envelope>"
    )
    respx.post(SOAP_URL).mock(return_value=httpx.Response(200, text=fault_xml))

    response = await client.post(
        "/api/users/bind",
        json={
            "fio": "Сидоров Сидор",
            "phone": "+79990000003",
            "permissions": ["INCOME_LIST"],
        },
    )
    user_id = response.json()["id"]
    user = await wait_for_status(app, user_id, {"FAILED"})
    assert "Превышено число попыток" in user["last_error"]

    entries = await repo.get_audit_entries_for_user(app.state.db, user_id)
    assert any(entry["soap_status"] == "SOAP_FAULT" for entry in entries)
    assert any("SOAP Fault" in (entry["error_text"] or "") for entry in entries)


@pytest.mark.parametrize(
    ("method", "payload", "expected", "error", "attempts"),
    [
        ("SendMessage", "<MessageId> </MessageId>", "FAILED", "MessageId", 3),
        ("GetMessage", "", "FAILED", "ProcessingStatus", 3),
        ("GetMessage", "<ProcessingStatus>COMPLETED</ProcessingStatus>", "FAILED", "Id", 3),
        ("GetMessage", "<ProcessingStatus>OTHER</ProcessingStatus>", "FAILED", "OTHER", 3),
        ("GetMessage", "<ProcessingStatus>FAILED</ProcessingStatus>", "FAILED", "FAILED", 1),
        (
            "GetBindPartnerStatus",
            "<ProcessingStatus>COMPLETED</ProcessingStatus>",
            "FAILED",
            "Result",
            3,
        ),
        ("GetBindPartnerStatus", "<Result>OTHER</Result>", "FAILED", "OTHER", 3),
        ("GetBindPartnerStatus", "<Result>COMPLETED</Result>", "FAILED", "Inn", 3),
        ("GetBindPartnerStatus", "<Result>FAILED</Result>", "FAILED", "FAILED", 1),
        (
            "GetBindPartnerStatus",
            "<Result>COMPLETED</Result><Inn>123456789012</Inn>",
            "COMPLETED",
            None,
            1,
        ),
    ],
)
@respx.mock
async def test_polling_contract(app, client, method, payload, expected, error, attempts):
    emulator = FakeFnsEmulator(status_polls_to_complete=1)
    reply = f"<{method}Response>{payload}</{method}Response>"
    if method == "GetBindPartnerStatus":
        reply = (
            "<GetMessageResponse><ProcessingStatus>COMPLETED</ProcessingStatus>"
            f"<Message>{reply}</Message></GetMessageResponse>"
        )
    xml = (
        '<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body>'
        f"{reply}</s:Body></s:Envelope>"
    )

    def handler(request):
        request_xml = request.content.decode()
        body = emulator.handle(request_xml)
        if f"<{method}Response" in body:
            body = xml
        return httpx.Response(200, text=body)

    respx.post(SOAP_URL).mock(side_effect=handler)
    response = await client.post(
        "/api/users/bind",
        json={"fio": "Иванов Иван", "phone": "+79990000001", "permissions": ["INCOME_LIST"]},
    )
    user_id = response.json()["id"]
    user = await wait_for_status(app, user_id, {"FAILED", "COMPLETED"}, timeout=2)
    assert user["status"] == expected
    assert user["next_poll_at"] is None
    if error:
        assert error in user["last_error"]
        assert user["inn"] is None
    else:
        assert user["inn"] == "123456789012"
        assert user["permissions"] == []  # запрошенное право не было подтверждено
    entries = await repo.get_audit_entries_for_user(app.state.db, user_id)
    replies = [entry for entry in entries if entry["payload"] == xml]
    assert len(replies) == attempts
    if attempts > 1:
        assert all(entry["soap_status"] == "MALFORMED_RESPONSE" for entry in replies)
        assert all(error in entry["error_text"] for entry in replies)
    else:
        assert replies[0]["soap_status"] == expected
    status = await client.get(f"/api/users/by-id/{user_id}")
    assert status.status_code == 200
    assert status.json()["status"] == expected
    assert status.json()["last_error"] == user["last_error"]


@pytest.mark.parametrize(
    ("code", "message", "calls"),
    [
        ("TAXPAYER_NOT_FOUND", "Самозанятый с таким телефоном не зарегистрирован", 2),
        ("ORDER_NOT_FOUND", "Заявка на привязку не найдена", 4),
    ],
)
@respx.mock
async def test_real_platform_error_is_terminal(app, client, code, message, calls):
    # Ответы стенда воспроизводятся независимо от реализации тестового эмулятора.
    xml = (Path(__file__).parent / "fixtures" / f"{code.lower()}.xml").read_bytes().rstrip(b"\n")
    replies = [
        b"<SendMessageResponse><MessageId>bind-msg</MessageId></SendMessageResponse>",
        (
            b"<GetMessageResponse><ProcessingStatus>COMPLETED</ProcessingStatus>"
            b"<Message><PostBindPartnerWithPhoneResponse><Id>app-1</Id>"
            b"</PostBindPartnerWithPhoneResponse></Message></GetMessageResponse>"
        ),
        b"<SendMessageResponse><MessageId>status-msg</MessageId></SendMessageResponse>",
    ]
    route = respx.post(SOAP_URL).mock(
        side_effect=[httpx.Response(200, content=body) for body in [*replies[: calls - 1], xml]]
    )
    post = await client.post(
        "/api/users/bind",
        json={"fio": "Тест ФНС", "phone": "+79990000001", "permissions": ["INCOME_LIST"]},
    )
    uid = post.json()["id"]
    user = await wait_for_status(app, uid, {"FAILED"}, timeout=2)
    assert route.call_count == calls
    assert user["last_error"] == f"{code}: {message}"
    assert user["attempts"] == 0 and user["next_poll_at"] is None
    assert user["inn"] is None
    assert (await client.get(post.headers["location"])).json()["last_error"] == user["last_error"]
    entries = await repo.get_audit_entries_for_user(app.state.db, uid)
    assert len(entries) == 2 * calls
    assert entries[-1]["payload"].encode() == xml
    assert entries[-1]["soap_status"] == "PLATFORM_ERROR"
    assert entries[-1]["error_text"] == user["last_error"]
    assert entries[-1]["related_message_id"] == ("bind-msg" if calls == 2 else "status-msg")
