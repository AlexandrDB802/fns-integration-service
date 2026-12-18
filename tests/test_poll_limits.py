"""Детерминированная проверка отправок, без ожидания реального часа."""

import asyncio
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from itertools import pairwise

import httpx
import pytest
import pytest_asyncio
import respx

from app import utils
from app.config import Settings
from app.db import repo
from app.db.database import Database
from app.db.migrations import apply_migrations
from app.main import create_app
from app.queue.rate_limiter import SharedPollRateLimiter
from app.services.audit import AuditService
from app.services.bind_service import BindService
from app.soap.client import SoapClient
from tests.conftest import make_settings
from tests.utils import wait_for_status
from tools.fake_fns import FakeFnsEmulator

SOAP_URL = "http://127.0.0.1:9/soap"


async def create_pending(db, phone):
    row, created = await repo.get_or_create_active_user(
        db, fio="Иванов Иван", phone=phone, requested_inn=None, permissions=["INCOME_LIST"]
    )
    assert created
    return row["id"]


@pytest_asyncio.fixture
async def status_step(monkeypatch, tmp_path):
    # Управляем UTC и исполнением шагов сами, без сканера и внешних адресов.
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(utils, "utc_now", lambda: now)

    def advance(seconds):
        nonlocal now
        now += timedelta(seconds=seconds)

    settings = Settings(
        _env_file=None,
        database_url=str(tmp_path / "poll.db"),
        soap_url=SOAP_URL,
        poll_shared_interval_seconds=0.01,
        scanner_tick_seconds=0.02,
        app_status_interval_seconds=720,
        retry_base_seconds=15,
        retry_max_seconds=300,
        max_attempts=10,
    )
    db = Database(settings.database_url)
    await db.connect()
    soap = SoapClient(settings, AuditService(db))
    try:
        await apply_migrations(db)
        await soap.start()
        service = BindService(db, soap, SharedPollRateLimiter(0), settings)
        uid = await create_pending(db, "+79990000001")
        await repo.update_user(
            db, uid, status="IN_PROGRESS", message_id="msg", application_id="app-1"
        )
        yield db, uid, service, settings, advance
    finally:
        await soap.stop()
        await db.close()


@respx.mock
async def test_status_limit_includes_http_errors_and_stale_jobs(status_step):
    db, uid, service, _, advance = status_step
    sent = []

    async def handler(request):
        assert b"GetBindPartnerStatusRequest" in request.content
        sent.append(utils.utc_now())
        # Резерв должен быть виден до ответа (в том числе при аварийной остановке).
        user = await repo.get_user(db, uid)
        assert user["next_poll_at"] == user["next_status_at"] == utils.iso_in(720)
        return httpx.Response(500, text="temporary error")

    respx.post(SOAP_URL).mock(side_effect=handler)
    for _ in range(6):
        await service.process_user_step(uid)
        advance(719)
        await service.process_user_step(uid)  # устаревшая задача из очереди
        advance(1)

    assert len(sent) == 6
    assert all(b - a >= timedelta(seconds=720) for a, b in pairwise(sent))
    assert sent[5] - sent[0] >= timedelta(hours=1)
    assert (await repo.get_user(db, uid))["attempts"] == 6


@pytest.mark.parametrize("backoff", [15, 900])
@respx.mock
async def test_timeout_respects_longer_delay_and_is_audited(status_step, backoff):
    db, uid, service, settings, _ = status_step
    settings.retry_base_seconds = settings.retry_max_seconds = backoff
    respx.post(SOAP_URL).mock(side_effect=httpx.ReadTimeout("test timeout"))
    await service.process_user_step(uid)
    user = await repo.get_user(db, uid)
    assert user["next_poll_at"] == utils.iso_in(max(backoff, 720))
    outgoing, incoming = await repo.get_audit_entries_for_user(db, uid)
    assert "GetBindPartnerStatusRequest" in outgoing["payload"]
    assert incoming["direction"] == "INCOMING"
    assert incoming["related_message_id"] == "app-1"
    assert incoming["payload"] == ""
    assert "ReadTimeout" in incoming["error_text"]


@respx.mock
async def test_business_deadline_does_not_block_status_message_retries(status_step):
    db, uid, service, _, advance = status_step
    sent = []

    def handler(request):
        operation = ET.fromstring(request.content).find("{*}Body")[0]
        sent.append((operation.tag.split("}")[-1], operation.findtext("{*}MessageId")))
        if len(sent) in (1, 5):
            assert operation.findtext("{*}Message/{*}GetBindPartnerStatusRequest/{*}Id") == "app-1"
            xml = f"<SendMessageResponse><MessageId>check-{len(sent)}</MessageId></SendMessageResponse>"
        elif len(sent) == 2:
            raise httpx.ReadTimeout("try again")
        elif len(sent) == 3:
            xml = "<GetMessageResponse><ProcessingStatus>IN_PROGRESS</ProcessingStatus></GetMessageResponse>"
        else:
            xml = (
                "<GetMessageResponse><ProcessingStatus>COMPLETED</ProcessingStatus>"
                "<Message><GetBindPartnerStatusResponse><Result>IN_PROGRESS</Result>"
                "</GetBindPartnerStatusResponse></Message></GetMessageResponse>"
            )
        return httpx.Response(200, text=xml)

    respx.post(SOAP_URL).mock(side_effect=handler)
    deadline = utils.iso_in(720)
    await service.process_user_step(uid)  # SendMessage(status)
    user = await repo.get_user(db, uid)
    assert user["next_status_at"] == deadline
    assert user["status_message_id"] == "check-1" and user["message_id"] == "msg"
    advance(5)
    await service.process_user_step(uid)  # GetMessage timeout
    user = await repo.get_user(db, uid)
    assert user["next_poll_at"] == utils.iso_in(15) and user["next_status_at"] == deadline
    advance(15)
    await service.process_user_step(uid)  # ProcessingStatus=IN_PROGRESS
    assert (await repo.get_user(db, uid))["status_message_id"] == "check-1"
    advance(5)
    await service.process_user_step(uid)  # Result=IN_PROGRESS
    user = await repo.get_user(db, uid)
    assert user["status_message_id"] is None and user["next_poll_at"] == deadline
    advance(694)
    await service.process_user_step(uid)  # t=719, ещё нельзя
    assert sent == [("SendMessageRequest", None)] + [("GetMessageRequest", "check-1")] * 3
    advance(1)
    await service.process_user_step(uid)
    assert len(sent) == 5
    assert (await repo.get_user(db, uid))["status_message_id"] == "check-5"


@respx.mock
async def test_restart_reads_saved_status_message_without_new_send(status_step):
    db, uid, service, settings, _ = status_step
    route = respx.post(SOAP_URL).mock(
        side_effect=[
            httpx.Response(
                200, text="<SendMessageResponse><MessageId>m2</MessageId></SendMessageResponse>"
            ),
            httpx.Response(
                200,
                text=(
                    "<GetMessageResponse><ProcessingStatus>COMPLETED</ProcessingStatus><Message>"
                    "<GetBindPartnerStatusResponse><Result>COMPLETED</Result><Inn>123456789012</Inn>"
                    "<Permissions>INCOME_LIST</Permissions></GetBindPartnerStatusResponse>"
                    "</Message></GetMessageResponse>"
                ),
            ),
        ]
    )
    await service.process_user_step(uid)
    assert (await repo.get_user(db, uid))["status_message_id"] == "m2"
    await db.close()

    # Новый пул, сканер и очередь. Время до следующей бизнес-проверки ещё не наступило.
    resumed = create_app(settings)
    async with resumed.router.lifespan_context(resumed):
        user = await wait_for_status(resumed, uid, {"COMPLETED"}, timeout=2)
        assert user["message_id"] == "msg" and user["application_id"] == "app-1"
        assert user["status_message_id"] is None
        assert user["next_status_at"] is None and user["next_poll_at"] is None
        assert user["inn"] == "123456789012"
        assert len(await repo.get_audit_entries_for_user(resumed.state.db, uid)) == 4
    assert route.call_count == 2
    assert b"GetBindPartnerStatusRequest" in route.calls[0].request.content
    request = ET.fromstring(route.calls[1].request.content)
    assert request.findtext("{*}Body/{*}GetMessageRequest/{*}MessageId") == "m2"


@respx.mock
async def test_shared_interval_between_actual_posts_with_slow_audit(status_step, monkeypatch):
    db, uid, _, settings, _ = status_step
    second = await create_pending(db, "+79990000002")
    await repo.update_user(db, second, status="IN_PROGRESS", message_id="msg-2")
    sent = []
    interval = 0.04
    audit = AuditService(db)
    log = audit.log
    writing = asyncio.Event()

    async def slow_log(**kwargs):
        if kwargs["direction"] == "OUTGOING" and kwargs["related_user_id"] == uid:
            writing.set()
            await asyncio.sleep(interval * 1.5)
        return await log(**kwargs)

    def handler(request):
        sent.append((time.monotonic(), request.content))
        return httpx.Response(500, text="try later")

    monkeypatch.setattr(audit, "log", slow_log)
    respx.post(SOAP_URL).mock(side_effect=handler)
    soap = SoapClient(settings, audit)
    await soap.start()
    try:
        service = BindService(db, soap, SharedPollRateLimiter(interval), settings)
        first = asyncio.create_task(service.process_user_step(uid))
        await asyncio.wait_for(writing.wait(), timeout=1)
        await asyncio.gather(first, service.process_user_step(second))
    finally:
        await soap.stop()

    assert len(sent) == 2
    assert b"GetBindPartnerStatusRequest" in sent[0][1]
    assert b"GetMessageRequest" in sent[1][1]
    assert sent[1][0] - sent[0][0] >= interval


@pytest.mark.parametrize(
    "header,seconds",
    [("120", 120), ("date", 120), (None, 15), ("bad date", 15), ("-1", 15), ("0", 15)],
)
@respx.mock
async def test_retry_after_for_read_preserves_message_and_attempts(status_step, header, seconds):
    db, uid, service, _, advance = status_step
    await repo.update_user(
        db, uid, attempts=2, status_message_id="m2", next_status_at=utils.iso_in(720)
    )
    if header == "date":
        header = format_datetime(utils.utc_now() + timedelta(seconds=seconds), usegmt=True)
    headers = {"Retry-After": header} if header is not None else {}
    route = respx.post(SOAP_URL).mock(
        side_effect=[
            httpx.Response(429, headers=headers, text="slow down"),
            httpx.Response(
                200,
                text="<GetMessageResponse><ProcessingStatus>IN_PROGRESS</ProcessingStatus></GetMessageResponse>",
            ),
        ]
    )
    await service.process_user_step(uid)
    user = await repo.get_user(db, uid)
    assert user["attempts"] == 2 and user["status_message_id"] == "m2"
    assert user["next_poll_at"] == utils.iso_in(seconds)
    assert user["next_status_at"] == utils.iso_in(720)
    _, incoming = await repo.get_audit_entries_for_user(db, uid)
    assert incoming["payload"] == "slow down" and incoming["http_status"] == 429
    assert incoming["retry_at"] == user["next_poll_at"]
    assert "429" in incoming["error_text"]
    advance(seconds - 1)
    await service.process_user_step(uid)
    assert route.call_count == 1
    advance(1)
    await service.process_user_step(uid)
    assert route.call_count == 2
    assert all(b"<a:MessageId>m2</a:MessageId>" in c.request.content for c in route.calls)
    assert (await repo.get_user(db, uid))["rate_limit_hits"] == 0


@pytest.mark.parametrize("seconds", [120, 900])
@respx.mock
async def test_rate_limited_status_send_keeps_business_deadline(status_step, seconds):
    db, uid, service, _, _ = status_step
    respx.post(SOAP_URL).mock(
        return_value=httpx.Response(429, headers={"Retry-After": str(seconds)})
    )
    await service.process_user_step(uid)
    user = await repo.get_user(db, uid)
    assert user["attempts"] == 0 and user["status_message_id"] is None
    assert user["next_poll_at"] == utils.iso_in(max(720, seconds))


@respx.mock
async def test_429_blocks_other_workers_and_survives_restart(status_step):
    db, uid, service, settings, advance = status_step
    other = await create_pending(db, "+79990000002")
    route = respx.post(SOAP_URL).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "120"}),
            httpx.Response(
                200, text="<SendMessageResponse><MessageId>m1</MessageId></SendMessageResponse>"
            ),
        ]
    )
    await service.process_user_step(uid)
    await service.process_user_step(other)
    assert route.call_count == 1
    assert not await repo.get_audit_entries_for_user(db, other)
    assert not await repo.list_due_users(db, utils.utc_now_iso())
    await db.close()
    resumed = create_app(settings)
    async with resumed.router.lifespan_context(resumed):
        await resumed.state.runner.stop()
        advance(119)
        await resumed.state.runner._bind_service.process_user_step(other)
        assert route.call_count == 1
        advance(1)
        await resumed.state.runner._bind_service.process_user_step(other)
        assert route.call_count == 2
        assert (await repo.get_user(resumed.state.db, other))["message_id"] == "m1"


@respx.mock
async def test_429_separate_limit_prevents_endless_wait(status_step):
    db, uid, service, settings, advance = status_step
    settings.max_rate_limit_hits = 3
    await repo.update_user(db, uid, status_message_id="m2", attempts=1)
    route = respx.post(SOAP_URL).mock(
        return_value=httpx.Response(429, headers={"Retry-After": "5"})
    )
    for _ in range(4):
        await service.process_user_step(uid)
        advance(5)
    user = await repo.get_user(db, uid)
    assert route.call_count == 3 and user["attempts"] == 1
    assert user["status"] == "FAILED" and user["next_poll_at"] is None
    assert "429" in user["last_error"]


@respx.mock
async def test_429_pauses_queued_and_new_binds_without_stopping_rest(monkeypatch, tmp_path):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    monkeypatch.setattr(utils, "utc_now", lambda: now)
    settings = make_settings(tmp_path, database_url=str(tmp_path / "paused.db"), queue_workers=2)
    app = create_app(settings)
    emulator = FakeFnsEmulator(status_polls_to_complete=1)
    started, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def handle(request):
        calls.append(utils.utc_now())
        if len(calls) == 1:
            started.set()
            await release.wait()
            return httpx.Response(429, headers={"Retry-After": "120"})
        return httpx.Response(200, text=emulator.handle(request.content.decode()))

    respx.post(settings.soap_url).mock(side_effect=handle)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
    ):

        async def post(phone):
            response = await client.post(
                "/api/users/bind",
                json={"fio": "Тест", "phone": phone, "permissions": ["INCOME_LIST"]},
            )
            assert response.status_code == 202
            return response.json()["id"]

        first = await post("+79990000001")
        await asyncio.wait_for(started.wait(), timeout=2)
        try:
            second = await asyncio.wait_for(post("+79990000002"), timeout=2)
        finally:
            release.set()

        async def drained():
            while app.state.runner.queue.pending_count():
                await asyncio.sleep(0.005)

        await asyncio.wait_for(drained(), timeout=2)
        third = await post("+79990000003")
        await asyncio.wait_for(drained(), timeout=2)
        assert (await client.get(f"/api/users/by-id/{first}")).json()["status"] == "PENDING"
        assert (await repo.get_user(app.state.db, first))["attempts"] == 0
        assert not await repo.get_audit_entries_for_user(app.state.db, second)
        assert not await repo.get_audit_entries_for_user(app.state.db, third)
        assert calls == [now]
        now += timedelta(seconds=120)
        for uid in (first, second, third):
            await wait_for_status(app, uid, {"COMPLETED"})
        assert calls[1:] == [now] * 12
