"""Детерминированная проверка отправок, без ожидания реального часа."""

import asyncio
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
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
from tests.utils import wait_for_status

SOAP_URL = "http://127.0.0.1:9/soap"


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
        uid = await repo.create_user(
            db, fio="Иванов Иван", phone="+79990000001", inn=None, permissions=["INCOME_LIST"]
        )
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
    second = await repo.create_user(
        db, fio="Петров Пётр", phone="+79990000002", inn=None, permissions=["INCOME_LIST"]
    )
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
