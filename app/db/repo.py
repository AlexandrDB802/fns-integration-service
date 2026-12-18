"""Репозитории: все запросы — на чистом SQL."""

import json
from typing import Any

from app.constants import ACTIVE_STATUSES, STATUS_IN_PROGRESS, STATUS_PENDING
from app.db.database import Database
from app.utils import utc_now_iso

_UPDATABLE_USER_FIELDS = frozenset(
    {
        "fio",
        "inn",
        "phone",
        "status",
        "permissions",
        "message_id",
        "application_id",
        "status_message_id",
        "next_status_at",
        "next_poll_at",
        "attempts",
        "last_error",
    }
)


def _row_to_user(row: dict[str, Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    user = dict(row)
    raw_permissions = user.get("permissions")
    user["permissions"] = json.loads(raw_permissions) if raw_permissions else []
    return user


async def create_user(
    db: Database,
    *,
    fio: str,
    inn: str | None,
    phone: str,
    permissions: list[str],
) -> int:
    now = utc_now_iso()
    row = await db.fetchone(
        """
        INSERT INTO users
            (fio, inn, phone, status, permissions, next_poll_at, attempts, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)
        RETURNING id
        """,
        (
            fio,
            inn,
            phone,
            STATUS_PENDING,
            json.dumps(permissions),
            now,
            now,
            now,
        ),
    )
    assert row is not None
    return int(row["id"])


async def get_user(db: Database, user_id: int) -> dict[str, Any] | None:
    row = await db.fetchone("SELECT * FROM users WHERE id = ?", (user_id,))
    return _row_to_user(row)


async def get_user_by_inn(db: Database, inn: str) -> dict[str, Any] | None:
    row = await db.fetchone("SELECT * FROM users WHERE inn = ? ORDER BY id DESC LIMIT 1", (inn,))
    return _row_to_user(row)


async def list_due_users(db: Database, now_iso: str, limit: int = 100) -> list[dict[str, Any]]:
    rows = await db.fetchall(
        """
        SELECT * FROM users
        WHERE status IN (?, ?)
          AND (next_poll_at IS NULL OR next_poll_at <= ?)
          AND (status_message_id IS NOT NULL OR next_status_at IS NULL OR next_status_at <= ?)
        ORDER BY next_poll_at
        LIMIT ?
        """,
        (*ACTIVE_STATUSES, now_iso, now_iso, limit),
    )
    return [user for user in (_row_to_user(row) for row in rows) if user is not None]


async def reserve_status_poll(
    db: Database, user_id: int, application_id: str, next_status_at: str
) -> bool:
    """Повторно проверяем срок после ожидания общего слота и до отправки SOAP."""
    now = utc_now_iso()
    row = await db.fetchone(
        """
        UPDATE users SET next_poll_at = ?, next_status_at = ?, updated_at = ?
        WHERE id = ? AND status = ? AND application_id = ?
          AND status_message_id IS NULL
          AND (next_poll_at IS NULL OR next_poll_at <= ?)
          AND (next_status_at IS NULL OR next_status_at <= ?)
        RETURNING id
        """,
        (
            next_status_at,
            next_status_at,
            now,
            user_id,
            STATUS_IN_PROGRESS,
            application_id,
            now,
            now,
        ),
    )
    return row is not None


async def update_user(db: Database, user_id: int, **fields: Any) -> None:
    if not fields:
        return
    unknown = set(fields) - _UPDATABLE_USER_FIELDS
    if unknown:
        raise ValueError(f"Неизвестные поля users: {sorted(unknown)}")
    if "permissions" in fields and isinstance(fields["permissions"], (list, tuple)):
        fields["permissions"] = json.dumps(list(fields["permissions"]))
    fields["updated_at"] = utc_now_iso()
    assignments = ", ".join(f"{name} = ?" for name in fields)
    params = [*fields.values(), user_id]
    await db.execute(f"UPDATE users SET {assignments} WHERE id = ?", params)


async def insert_audit_entry(
    db: Database,
    *,
    direction: str,
    method_name: str,
    payload: str,
    related_user_id: int | None = None,
    related_message_id: str | None = None,
    http_status: int | None = None,
    soap_status: str | None = None,
    error_text: str | None = None,
) -> int:
    row = await db.fetchone(
        """
        INSERT INTO integration_audit_log
            (created_at, direction, method_name, payload, related_user_id,
             related_message_id, http_status, soap_status, error_text)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        RETURNING id
        """,
        (
            utc_now_iso(),
            direction,
            method_name,
            payload,
            related_user_id,
            related_message_id,
            http_status,
            soap_status,
            error_text,
        ),
    )
    assert row is not None
    return int(row["id"])


async def get_audit_entries_for_user(db: Database, user_id: int) -> list[dict[str, Any]]:
    return await db.fetchall(
        "SELECT * FROM integration_audit_log WHERE related_user_id = ? ORDER BY id",
        (user_id,),
    )
