ALTER TABLE users ADD COLUMN requested_inn TEXT;
ALTER TABLE users ADD COLUMN rate_limit_hits INTEGER NOT NULL DEFAULT 0;
ALTER TABLE integration_audit_log ADD COLUMN retry_at TEXT;
CREATE INDEX idx_audit_retry_at ON integration_audit_log(retry_at) WHERE retry_at IS NOT NULL;
CREATE INDEX idx_requested_inn ON users(requested_inn) WHERE inn IS NULL;

-- Приводим активные телефоны старого формата к тем же ключам, что и в POST.
WITH numbers AS (
    SELECT id, replace(replace(replace(replace(replace(phone, ' ', ''), '(', ''),
           ')', ''), '-', ''), char(9), '') AS num
    FROM users WHERE status IN ('PENDING', 'IN_PROGRESS')
)
UPDATE users SET phone = CASE
    WHEN substr(num, 1, 1) = '+' THEN num
    WHEN length(num) = 10 THEN '+7' || num
    WHEN length(num) = 11 AND substr(num, 1, 1) IN ('7','8') THEN '+7' || substr(num, 2)
    ELSE '+' || num END
FROM numbers WHERE users.id = numbers.id AND num <> '' AND num NOT GLOB '*[^+0-9]*';

-- Приоритет уже отправленным операциям, при равенстве — самой ранней заявке.
WITH ranked AS MATERIALIZED (
    SELECT id, first_value(id) OVER (
        PARTITION BY phone ORDER BY (status_message_id IS NOT NULL) DESC,
        (application_id IS NOT NULL) DESC, (message_id IS NOT NULL) DESC, id
    ) AS keep_id
    FROM users WHERE status IN ('PENDING', 'IN_PROGRESS')
)
UPDATE users SET status = 'FAILED', next_poll_at = NULL, next_status_at = NULL,
    updated_at = strftime('%Y-%m-%dT%H:%M:%f+00:00', 'now'),
    last_error = 'DUPLICATE_ACTIVE_PHONE: обработка продолжена по заявке ' || keep_id
                 || coalesce('; ' || last_error, '')
FROM ranked WHERE users.id = ranked.id AND ranked.id <> keep_id;

CREATE UNIQUE INDEX uq_users_active_phone ON users(phone)
    WHERE status IN ('PENDING', 'IN_PROGRESS');