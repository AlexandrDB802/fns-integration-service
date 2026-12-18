"""Сервис аудит-лога: сохраняет каждый SOAP-запрос и ответ (raw XML как есть)."""

from app.db import repo
from app.db.database import Database


class AuditService:
    def __init__(self, db: Database) -> None:
        self._db = db

    async def log(
        self,
        *,
        direction: str,
        method_name: str,
        payload: str,
        related_user_id: int | None = None,
        related_message_id: str | None = None,
        http_status: int | None = None,
        soap_status: str | None = None,
        error_text: str | None = None,
        retry_at: str | None = None,
    ) -> int:
        return await repo.insert_audit_entry(
            self._db,
            direction=direction,
            method_name=method_name,
            payload=payload,
            related_user_id=related_user_id,
            related_message_id=related_message_id,
            http_status=http_status,
            soap_status=soap_status,
            error_text=error_text,
            retry_at=retry_at,
        )
