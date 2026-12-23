ALTER TABLE runs
    ADD COLUMN min_retained_run_seq INTEGER NOT NULL DEFAULT 1
    CHECK (min_retained_run_seq >= 1);

CREATE TABLE outbox_events (
    event_id BLOB NOT NULL PRIMARY KEY
        CHECK (typeof(event_id) = 'blob' AND length(event_id) = 16),
    tenant_id BLOB NOT NULL
        CHECK (typeof(tenant_id) = 'blob' AND length(tenant_id) = 16),
    run_id BLOB NOT NULL
        CHECK (typeof(run_id) = 'blob' AND length(run_id) = 16),
    run_seq INTEGER NOT NULL CHECK (run_seq >= 1),
    event_type TEXT NOT NULL CHECK (length(event_type) > 0),
    payload_bytes BLOB NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('PENDING', 'DISPATCHED', 'QUARANTINED')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at_us INTEGER NOT NULL CHECK (next_attempt_at_us >= 0),
    last_error TEXT NOT NULL DEFAULT '',
    occurred_at_us INTEGER NOT NULL CHECK (occurred_at_us >= 0),
    created_at_us INTEGER NOT NULL CHECK (created_at_us >= 0),
    dispatched_at_us INTEGER NOT NULL DEFAULT 0 CHECK (dispatched_at_us >= 0),
    UNIQUE (tenant_id, run_id, run_seq),
    FOREIGN KEY (tenant_id) REFERENCES tenants(tenant_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, run_id) REFERENCES runs(tenant_id, run_id) ON DELETE RESTRICT
) STRICT;

CREATE INDEX idx_outbox_events_due
    ON outbox_events (status, next_attempt_at_us ASC, tenant_id ASC, run_id ASC, run_seq ASC);

CREATE INDEX idx_outbox_events_hol
    ON outbox_events (tenant_id, run_id, status, run_seq ASC);

CREATE INDEX idx_outbox_events_dispatched
    ON outbox_events (status, dispatched_at_us ASC, event_id ASC);

CREATE INDEX idx_outbox_events_tenant
    ON outbox_events (tenant_id);

CREATE TABLE run_events_replay (
    tenant_id BLOB NOT NULL
        CHECK (typeof(tenant_id) = 'blob' AND length(tenant_id) = 16),
    run_id BLOB NOT NULL
        CHECK (typeof(run_id) = 'blob' AND length(run_id) = 16),
    run_seq INTEGER NOT NULL CHECK (run_seq >= 1),
    event_id BLOB NOT NULL UNIQUE
        CHECK (typeof(event_id) = 'blob' AND length(event_id) = 16),
    event_type TEXT NOT NULL CHECK (length(event_type) > 0),
    server_event_bytes BLOB NOT NULL,
    recorded_at_us INTEGER NOT NULL CHECK (recorded_at_us >= 0),
    retain_until_us INTEGER NOT NULL CHECK (retain_until_us >= recorded_at_us + 300000000),
    PRIMARY KEY (tenant_id, run_id, run_seq),
    FOREIGN KEY (tenant_id) REFERENCES tenants(tenant_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, run_id) REFERENCES runs(tenant_id, run_id) ON DELETE RESTRICT
) STRICT;

CREATE INDEX idx_run_events_replay_retain
    ON run_events_replay (retain_until_us ASC, tenant_id ASC, run_id ASC, run_seq ASC);

CREATE INDEX idx_run_events_replay_tenant
    ON run_events_replay (tenant_id);
