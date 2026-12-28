CREATE TABLE users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    telegram_id INTEGER NOT NULL UNIQUE,
    chat_id INTEGER NOT NULL,
    created_at DATETIME NOT NULL DEFAULT (CAST(unixepoch('subsec') * 1000 AS INTEGER))
);

CREATE TABLE monitors (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    url TEXT NOT NULL CHECK (length(url) <= 2048),
    host TEXT NOT NULL,
    interval_seconds INTEGER NOT NULL CHECK (interval_seconds BETWEEN 60 AND 86400),
    timeout_seconds INTEGER NOT NULL CHECK (timeout_seconds BETWEEN 1 AND 30),
    expected_min INTEGER NOT NULL DEFAULT 200 CHECK (expected_min BETWEEN 100 AND 599),
    expected_max INTEGER NOT NULL DEFAULT 299 CHECK (expected_max BETWEEN expected_min AND 599),
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    status TEXT NOT NULL DEFAULT 'UNKNOWN' CHECK (status IN ('UNKNOWN', 'UP', 'DOWN')),
    failures INTEGER NOT NULL DEFAULT 0 CHECK (failures BETWEEN 0 AND 3),
    successes INTEGER NOT NULL DEFAULT 0 CHECK (successes BETWEEN 0 AND 2),
    first_failure_at DATETIME,
    last_checked_at DATETIME,
    next_check_at DATETIME NOT NULL DEFAULT (CAST(unixepoch('subsec') * 1000 AS INTEGER)),
    last_status_code INTEGER NOT NULL DEFAULT 0,
    last_latency_ms INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    lease_token INTEGER NOT NULL DEFAULT 0,
    lease_until DATETIME,
    created_at DATETIME NOT NULL DEFAULT (CAST(unixepoch('subsec') * 1000 AS INTEGER)),
    UNIQUE (user_id, url)
);
CREATE INDEX monitors_due ON monitors(next_check_at, id) WHERE enabled=1;
CREATE INDEX monitors_host_lease ON monitors(host, lease_until);

CREATE TABLE check_results (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    monitor_id INTEGER NOT NULL REFERENCES monitors(id) ON DELETE CASCADE,
    run_token INTEGER NOT NULL,
    checked_at DATETIME NOT NULL,
    latency_ms INTEGER NOT NULL,
    status_code INTEGER NOT NULL,
    success INTEGER NOT NULL CHECK (success IN (0, 1)),
    error_kind TEXT NOT NULL,
    UNIQUE (monitor_id, run_token)
);
CREATE INDEX check_results_history ON check_results(monitor_id, checked_at DESC, id DESC);
CREATE INDEX check_results_retention ON check_results(checked_at);

CREATE TABLE incidents (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    monitor_id INTEGER NOT NULL REFERENCES monitors(id) ON DELETE CASCADE,
    started_at DATETIME NOT NULL,
    confirmed_at DATETIME NOT NULL,
    ended_at DATETIME,
    resolution TEXT CHECK (resolution IN ('recovered', 'paused'))
);
CREATE UNIQUE INDEX incidents_one_open ON incidents(monitor_id) WHERE ended_at IS NULL;

CREATE TABLE notification_outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    monitor_id INTEGER NOT NULL REFERENCES monitors(id) ON DELETE CASCADE,
    incident_id INTEGER NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    event TEXT NOT NULL CHECK (event IN ('down', 'up')),
    chat_id INTEGER NOT NULL,
    body TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at DATETIME NOT NULL DEFAULT (CAST(unixepoch('subsec') * 1000 AS INTEGER)),
    lease_until DATETIME,
    lease_token INTEGER NOT NULL DEFAULT 0,
    sent_at DATETIME,
    dead_at DATETIME,
    last_error TEXT NOT NULL DEFAULT '',
    created_at DATETIME NOT NULL DEFAULT (CAST(unixepoch('subsec') * 1000 AS INTEGER)),
    UNIQUE (incident_id, event, chat_id)
);
CREATE INDEX outbox_due ON notification_outbox(next_attempt_at, id) WHERE sent_at IS NULL AND dead_at IS NULL;
CREATE INDEX outbox_ordering ON notification_outbox(monitor_id, id) WHERE sent_at IS NULL AND dead_at IS NULL;
