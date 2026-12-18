import asyncio

import httpx
import pytest
import respx

from app.db import repo
from app.main import create_app
from tests.conftest import make_settings
from tests.utils import wait_for_status
from tools.fake_fns import FakeFnsEmulator

PAYLOAD = {
    "fio": "Иванов Иван",
    "inn": "123456789012",
    "phone": "+79990000001",
    "permissions": ["INCOME_LIST", "TAX_PAYMENT"],
}


async def test_bind_validation_empty_permissions(client):
    response = await client.post(
        "/api/users/bind",
        json={"fio": "Иванов Иван", "phone": "+79990000001", "permissions": []},
    )
    assert response.status_code == 422


async def test_bind_validation_unknown_permission(client):
    response = await client.post(
        "/api/users/bind",
        json={
            "fio": "Иванов Иван",
            "phone": "+79990000001",
            "permissions": ["UNKNOWN_PERMISSION"],
        },
    )
    assert response.status_code == 422


async def test_get_unknown_inn_returns_404(client):
    response = await client.get("/api/users/123456789012")
    assert response.status_code == 404


@pytest.mark.parametrize(
    ("field", "value"), [("fio", "  "), ("phone", "     "), ("phone", "  12  ")]
)
async def test_bind_validates_normalized_fields(client, field, value):
    data = {"fio": "Иванов Иван", "phone": "+79990000001", "permissions": ["INCOME_LIST"]}
    data[field] = value
    response = await client.post("/api/users/bind", json=data)
    assert response.status_code == 422


async def test_bind_schedules_in_event_loop_and_returns_status_url(app, client, monkeypatch):
    # Останавливаем сканер, чтобы проверить именно триггер POST и состояние до SOAP.
    runner = app.state.runner
    await runner.stop()
    scheduled = []

    def schedule(user_id):
        scheduled.append((user_id, asyncio.get_running_loop()))

    monkeypatch.setattr(runner, "schedule_user", schedule)
    response = await client.post(
        "/api/users/bind",
        json={"fio": " Иванов Иван ", "phone": " +79990000001 ", "permissions": ["INCOME_LIST"]},
    )
    user_id = response.json()["id"]
    assert scheduled == [(user_id, asyncio.get_running_loop())]
    assert response.headers["location"] == f"/api/users/by-id/{user_id}"
    pending = await client.get(response.headers["location"])
    assert pending.status_code == 200
    assert pending.json()["status"] == "PENDING"
    assert pending.json()["fio"] == "Иванов Иван"
    assert pending.json()["phone"] == "+79990000001"
    assert (await client.get(f"/api/users/by-id/{user_id + 1}")).status_code == 404


async def test_bind_returns_202_and_pending_user(client, app):
    response = await client.post(
        "/api/users/bind",
        json={
            "fio": "Иванов Иван Иванович",
            "inn": "123456789012",
            "phone": "+79990000001",
            "permissions": ["INCOME_LIST", "TAX_PAYMENT", "INCOME_LIST"],
        },
    )
    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "PENDING"
    # дубликаты схлопываются, порядок сохраняется
    assert body["permissions"] == ["INCOME_LIST", "TAX_PAYMENT"]
    # ИНН появляется только после успешного ответа SOAP
    assert body["inn"] is None
    assert body["message_id"] is None
    assert body["application_id"] is None
    # запись создана в БД
    user = await repo.get_user(app.state.db, body["id"])
    assert user is not None
    assert user["fio"] == "Иванов Иван Иванович"


async def test_200_concurrent_binds_create_one_pending_job(app, client):
    await app.state.runner.stop()
    responses = await asyncio.gather(
        *(client.post("/api/users/bind", json=PAYLOAD) for _ in range(200))
    )
    assert {r.status_code for r in responses} == {202}
    assert len({r.json()["id"] for r in responses}) == 1
    assert len({r.headers["location"] for r in responses}) == 1
    assert (await app.state.db.fetchone("SELECT count(*) AS n FROM users"))["n"] == 1
    assert app.state.runner.queue.queue_size() == 1


@respx.mock
async def test_duplicate_while_first_send_is_running_with_two_workers(tmp_path):
    settings = make_settings(tmp_path, database_url=str(tmp_path / "race.db"), queue_workers=2)
    app = create_app(settings)
    started, release = asyncio.Event(), asyncio.Event()
    emulator = FakeFnsEmulator(status_polls_to_complete=1)
    binds = []

    async def handle(request):
        if b"PostBindPartnerWithPhoneRequest" in request.content:
            binds.append(request.content)
            started.set()
            await release.wait()
        return httpx.Response(200, text=emulator.handle(request.content.decode()))

    respx.post(settings.soap_url).mock(side_effect=handle)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
    ):
        first = await client.post("/api/users/bind", json=PAYLOAD)
        try:
            await asyncio.wait_for(started.wait(), timeout=2)
            again = await client.post("/api/users/bind", json=PAYLOAD)
            assert first.json()["id"] == again.json()["id"]
        finally:
            release.set()
        await wait_for_status(app, first.json()["id"], {"COMPLETED"})
        assert len(binds) == 1


async def test_normalized_replay_and_conflicting_payloads(app, client):
    await app.state.runner.stop()
    first = await client.post("/api/users/bind", json=PAYLOAD)
    uid = first.json()["id"]
    await repo.update_user(app.state.db, uid, status="IN_PROGRESS", message_id="m1")
    for phone in ("8 (999) 000-00-01", "79990000001", "9990000001", "+7 999 000 00 01"):
        replay = await client.post(
            "/api/users/bind",
            json={
                **PAYLOAD,
                "phone": phone,
                "permissions": ["tax_payment", "INCOME_LIST", "TAX_PAYMENT"],
            },
        )
        assert replay.status_code == 202
        assert replay.headers["location"] == first.headers["location"]
        assert replay.json()["status"] == "IN_PROGRESS"
        assert replay.json()["phone"] == PAYLOAD["phone"]
    for change in (
        {"inn": None},
        {"inn": "987654321098"},
        {"fio": "Петров Иван"},
        {"permissions": ["INCOME_LIST"]},
    ):
        conflict = await client.post("/api/users/bind", json={**PAYLOAD, **change})
        assert conflict.status_code == 409
        assert PAYLOAD["fio"] not in conflict.text
    assert (await repo.get_user(app.state.db, uid))["permissions"] == PAYLOAD["permissions"]


@pytest.mark.parametrize("terminal", ["FAILED", "COMPLETED"])
async def test_latest_by_inn_across_states_and_new_binding(app, client, terminal):
    await app.state.runner.stop()
    path = f"/api/users/{PAYLOAD['inn']}"
    first = await client.post("/api/users/bind", json=PAYLOAD)
    uid = first.json()["id"]
    for status in ("PENDING", "IN_PROGRESS", terminal):
        confirmed = PAYLOAD["inn"] if status == "COMPLETED" else None
        await repo.update_user(app.state.db, uid, status=status, inn=confirmed)
        response = await client.get(path)
        assert response.status_code == 200
        body = response.json()
        assert body["status"] == status and body["id"] == uid
        assert body["requested_inn"] == PAYLOAD["inn"] and body["inn"] == confirmed
        assert body["inn_mismatch"] is False
    later = await client.post("/api/users/bind", json=PAYLOAD)
    assert later.status_code == 202 and later.json()["id"] != uid
    assert (await client.get(path)).json()["id"] == later.json()["id"]
    assert (await client.get(first.headers["location"])).json()["status"] == terminal


@respx.mock
async def test_confirmed_inn_replaces_mistyped_lookup(app, client):
    confirmed = "987654321098"
    emulator = FakeFnsEmulator(status_polls_to_complete=1, inn=confirmed)
    respx.post(app.state.settings.soap_url).mock(
        side_effect=lambda r: httpx.Response(200, text=emulator.handle(r.content.decode()))
    )
    post = await client.post("/api/users/bind", json=PAYLOAD)
    await wait_for_status(app, post.json()["id"], {"COMPLETED"})
    by_id = (await client.get(post.headers["location"])).json()
    assert by_id["inn"] == confirmed and by_id["requested_inn"] == PAYLOAD["inn"]
    assert by_id["inn_mismatch"] is True
    assert (await client.get(f"/api/users/{confirmed}")).json() == by_id
    assert (await client.get(f"/api/users/{PAYLOAD['inn']}")).status_code == 404
