import asyncio

import pytest

from app.db import repo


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
