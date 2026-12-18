CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    fio TEXT NOT NULL,
    inn TEXT,
    phone TEXT NOT NULL,
    status TEXT NOT NULL,
    permissions TEXT NOT NULL,
    message_id TEXT,
    application_id TEXT,
    next_poll_at TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_users_inn ON users (inn);
CREATE INDEX IF NOT EXISTS idx_users_status_next_poll_at ON users (status, next_poll_at);

CREATE TABLE IF NOT EXISTS integration_audit_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    direction TEXT NOT NULL,
    method_name TEXT NOT NULL,
    payload TEXT NOT NULL,
    related_user_id INTEGER,
    related_message_id TEXT,
    http_status INTEGER,
    soap_status TEXT,
    error_text TEXT,
    FOREIGN KEY (related_user_id) REFERENCES users (id)
);

CREATE INDEX IF NOT EXISTS idx_audit_related_user
    ON integration_audit_log (related_user_id, created_at);
CREATE INDEX IF NOT EXISTS idx_audit_related_message
    ON integration_audit_log (related_message_id);
