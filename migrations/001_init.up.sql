CREATE TABLE users (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    telegram_id bigint NOT NULL UNIQUE,
    chat_id bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE monitors (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id bigint NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    url text NOT NULL CHECK (length(url) <= 2048),
    host text NOT NULL,
    interval_seconds integer NOT NULL CHECK (interval_seconds BETWEEN 60 AND 86400),
    timeout_seconds integer NOT NULL CHECK (timeout_seconds BETWEEN 1 AND 30),
    expected_min integer NOT NULL DEFAULT 200 CHECK (expected_min BETWEEN 100 AND 599),
    expected_max integer NOT NULL DEFAULT 299 CHECK (expected_max BETWEEN expected_min AND 599),
    enabled boolean NOT NULL DEFAULT true,
    status text NOT NULL DEFAULT 'UNKNOWN' CHECK (status IN ('UNKNOWN', 'UP', 'DOWN')),
    failures integer NOT NULL DEFAULT 0 CHECK (failures BETWEEN 0 AND 3),
    successes integer NOT NULL DEFAULT 0 CHECK (successes BETWEEN 0 AND 2),
    first_failure_at timestamptz,
    last_checked_at timestamptz,
    next_check_at timestamptz NOT NULL DEFAULT now(),
    last_status_code integer NOT NULL DEFAULT 0,
    last_latency_ms bigint NOT NULL DEFAULT 0,
    last_error text NOT NULL DEFAULT '',
    lease_token bigint NOT NULL DEFAULT 0,
    lease_until timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (user_id, url)
);
CREATE INDEX monitors_due ON monitors(next_check_at, id) WHERE enabled;
CREATE INDEX monitors_host_lease ON monitors(host, lease_until);

CREATE TABLE check_results (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    monitor_id bigint NOT NULL REFERENCES monitors(id) ON DELETE CASCADE,
    run_token bigint NOT NULL,
    checked_at timestamptz NOT NULL,
    latency_ms bigint NOT NULL,
    status_code integer NOT NULL,
    success boolean NOT NULL,
    error_kind text NOT NULL,
    UNIQUE (monitor_id, run_token)
);
CREATE INDEX check_results_history ON check_results(monitor_id, checked_at DESC);
CREATE INDEX check_results_retention ON check_results(checked_at);

CREATE TABLE incidents (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    monitor_id bigint NOT NULL REFERENCES monitors(id) ON DELETE CASCADE,
    started_at timestamptz NOT NULL,
    confirmed_at timestamptz NOT NULL,
    ended_at timestamptz,
    resolution text CHECK (resolution IN ('recovered', 'paused'))
);
CREATE UNIQUE INDEX incidents_one_open ON incidents(monitor_id) WHERE ended_at IS NULL;

CREATE TABLE notification_outbox (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    monitor_id bigint NOT NULL REFERENCES monitors(id) ON DELETE CASCADE,
    incident_id bigint NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    event text NOT NULL CHECK (event IN ('down', 'up')),
    chat_id bigint NOT NULL,
    body text NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    lease_until timestamptz,
    lease_token bigint NOT NULL DEFAULT 0,
    sent_at timestamptz,
    dead_at timestamptz,
    last_error text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (incident_id, event, chat_id)
);
CREATE INDEX outbox_due ON notification_outbox(next_attempt_at, id) WHERE sent_at IS NULL AND dead_at IS NULL;
CREATE INDEX outbox_ordering ON notification_outbox(monitor_id, id) WHERE sent_at IS NULL AND dead_at IS NULL;
