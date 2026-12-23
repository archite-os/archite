ALTER TABLE runs ADD COLUMN adapter_id TEXT NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN repo_path TEXT NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN base_ref TEXT NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN base_sha TEXT NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN next_log_seq INTEGER NOT NULL DEFAULT 1 CHECK (next_log_seq >= 1);

CREATE INDEX idx_runs_run_state_created
    ON runs (run_state, created_at_us ASC, run_id ASC);

ALTER TABLE nodes ADD COLUMN kind TEXT NOT NULL DEFAULT 'TASK'
    CHECK (kind IN ('TASK', 'PLAN', 'VERIFY', 'INTEGRATE'));

CREATE TABLE attempts (
    tenant_id BLOB NOT NULL
        CHECK (typeof(tenant_id) = 'blob' AND length(tenant_id) = 16),
    run_id BLOB NOT NULL
        CHECK (typeof(run_id) = 'blob' AND length(run_id) = 16),
    node_id BLOB NOT NULL
        CHECK (typeof(node_id) = 'blob' AND length(node_id) = 16),
    attempt_id BLOB NOT NULL
        CHECK (typeof(attempt_id) = 'blob' AND length(attempt_id) = 16),
    state TEXT NOT NULL CHECK (state IN ('RUNNING', 'COMPLETED', 'FAILED', 'CANCELLED', 'INTERRUPTED')),
    worktree_path TEXT NOT NULL DEFAULT '',
    exit_code INTEGER,
    started_at_us INTEGER NOT NULL CHECK (started_at_us >= 0),
    ended_at_us INTEGER NOT NULL DEFAULT 0 CHECK (ended_at_us >= 0),
    PRIMARY KEY (tenant_id, run_id, node_id, attempt_id),
    FOREIGN KEY (tenant_id) REFERENCES tenants(tenant_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, run_id) REFERENCES runs(tenant_id, run_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, run_id, node_id) REFERENCES nodes(tenant_id, run_id, node_id) ON DELETE RESTRICT
) STRICT;

CREATE INDEX idx_attempts_state
    ON attempts (state, started_at_us ASC);

CREATE TABLE log_chunks (
    tenant_id BLOB NOT NULL
        CHECK (typeof(tenant_id) = 'blob' AND length(tenant_id) = 16),
    run_id BLOB NOT NULL
        CHECK (typeof(run_id) = 'blob' AND length(run_id) = 16),
    node_id BLOB NOT NULL
        CHECK (typeof(node_id) = 'blob' AND length(node_id) = 16),
    attempt_id BLOB NOT NULL
        CHECK (typeof(attempt_id) = 'blob' AND length(attempt_id) = 16),
    log_seq INTEGER NOT NULL CHECK (log_seq >= 1),
    run_seq INTEGER NOT NULL CHECK (run_seq >= 1),
    stream TEXT NOT NULL CHECK (stream IN ('stdout', 'stderr', 'verifier')),
    raw_len INTEGER NOT NULL CHECK (raw_len >= 0 AND raw_len <= 65536),
    segment_rel_path TEXT NOT NULL CHECK (length(segment_rel_path) > 0),
    byte_offset INTEGER NOT NULL CHECK (byte_offset >= 0),
    compressed_len INTEGER NOT NULL CHECK (compressed_len > 0),
    created_at_us INTEGER NOT NULL CHECK (created_at_us >= 0),
    retained_until_us INTEGER NOT NULL CHECK (retained_until_us >= created_at_us),
    PRIMARY KEY (tenant_id, run_id, log_seq),
    FOREIGN KEY (tenant_id) REFERENCES tenants(tenant_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, run_id) REFERENCES runs(tenant_id, run_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, run_id, node_id, attempt_id) REFERENCES attempts(tenant_id, run_id, node_id, attempt_id) ON DELETE RESTRICT
) STRICT;

CREATE INDEX idx_log_chunks_retain
    ON log_chunks (retained_until_us ASC);

CREATE INDEX idx_log_chunks_filter
    ON log_chunks (tenant_id, run_id, node_id, attempt_id, log_seq ASC);

CREATE INDEX idx_log_chunks_segment
    ON log_chunks (segment_rel_path);
