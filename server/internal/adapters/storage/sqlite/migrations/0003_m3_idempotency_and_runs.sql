CREATE TABLE rpc_idempotency_keys (
    tenant_id BLOB NOT NULL
        CHECK (typeof(tenant_id) = 'blob' AND length(tenant_id) = 16),
    operator_id BLOB NOT NULL
        CHECK (typeof(operator_id) = 'blob' AND length(operator_id) = 16),
    rpc_method TEXT NOT NULL CHECK (length(rpc_method) > 0),
    idempotency_key TEXT NOT NULL CHECK (length(idempotency_key) > 0),
    status TEXT NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
    request_jcs_sha256 TEXT NOT NULL CHECK (length(request_jcs_sha256) = 64),
    response_bytes BLOB,
    created_at_us INTEGER NOT NULL CHECK (created_at_us >= 0),
    expires_at_us INTEGER NOT NULL CHECK (expires_at_us >= created_at_us),
    CHECK (status = 'IN_PROGRESS' OR response_bytes IS NOT NULL),
    PRIMARY KEY (tenant_id, operator_id, rpc_method, idempotency_key),
    FOREIGN KEY (tenant_id) REFERENCES tenants(tenant_id) ON DELETE RESTRICT
) STRICT;

CREATE INDEX idx_rpc_idempotency_expiry
    ON rpc_idempotency_keys (expires_at_us);

ALTER TABLE runs ADD COLUMN scope_id TEXT NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN objective TEXT NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN effective_tier INTEGER NOT NULL DEFAULT 1 CHECK (effective_tier >= 0);
ALTER TABLE runs ADD COLUMN run_state TEXT NOT NULL DEFAULT ''
    CHECK (run_state IN ('', 'QUEUED', 'PLANNING', 'AWAITING_HUMAN', 'RUNNING', 'VERIFYING', 'INTEGRATING', 'FROZEN_EMERGENCY', 'FROZEN_NEEDS_RETRY', 'COMPLETED', 'FAILED_TERMINAL', 'CANCELLED'));

CREATE INDEX idx_runs_tenant_scope_created
    ON runs (tenant_id, scope_id, created_at_us DESC, run_id DESC);
