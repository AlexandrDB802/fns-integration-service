ALTER TABLE users ADD COLUMN status_message_id TEXT;
ALTER TABLE users ADD COLUMN next_status_at TEXT;

-- Не ускоряем уже запланированные проверки заявок при обновлении со схемы 001.
UPDATE users SET next_status_at = next_poll_at
WHERE status = 'IN_PROGRESS' AND application_id IS NOT NULL;