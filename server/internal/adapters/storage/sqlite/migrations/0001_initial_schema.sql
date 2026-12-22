CREATE TABLE tenants (
    tenant_id BLOB NOT NULL PRIMARY KEY
        CHECK (typeof(tenant_id) = 'blob' AND length(tenant_id) = 16),
    slug TEXT NOT NULL UNIQUE CHECK (length(slug) > 0),
    status TEXT NOT NULL CHECK (status IN ('active', 'suspended', 'revoked')),
    is_system INTEGER NOT NULL CHECK (is_system IN (0, 1)),
    next_revocation_seq INTEGER NOT NULL DEFAULT 1 CHECK (next_revocation_seq >= 1),
    created_at_us INTEGER NOT NULL CHECK (created_at_us >= 0)
) STRICT;

CREATE TABLE runs (
    tenant_id BLOB NOT NULL
        CHECK (typeof(tenant_id) = 'blob' AND length(tenant_id) = 16),
    run_id BLOB NOT NULL
        CHECK (typeof(run_id) = 'blob' AND length(run_id) = 16),
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'failed', 'cancelled')),
    next_run_seq INTEGER NOT NULL DEFAULT 1 CHECK (next_run_seq >= 1),
    created_at_us INTEGER NOT NULL CHECK (created_at_us >= 0),
    updated_at_us INTEGER NOT NULL CHECK (updated_at_us >= 0),
    PRIMARY KEY (tenant_id, run_id),
    FOREIGN KEY (tenant_id) REFERENCES tenants(tenant_id) ON DELETE RESTRICT
) STRICT;

CREATE INDEX idx_runs_tenant_created_run
    ON runs (tenant_id, created_at_us DESC, run_id DESC);

CREATE TABLE nodes (
    tenant_id BLOB NOT NULL
        CHECK (typeof(tenant_id) = 'blob' AND length(tenant_id) = 16),
    run_id BLOB NOT NULL
        CHECK (typeof(run_id) = 'blob' AND length(run_id) = 16),
    node_id BLOB NOT NULL
        CHECK (typeof(node_id) = 'blob' AND length(node_id) = 16),
    state TEXT NOT NULL CHECK (state IN ('pending', 'running', 'completed', 'failed', 'cancelled', 'skipped')),
    last_applied_run_seq INTEGER NOT NULL DEFAULT 0 CHECK (last_applied_run_seq >= 0),
    infra_retries INTEGER NOT NULL DEFAULT 0 CHECK (infra_retries >= 0),
    created_at_us INTEGER NOT NULL CHECK (created_at_us >= 0),
    updated_at_us INTEGER NOT NULL CHECK (updated_at_us >= 0),
    PRIMARY KEY (tenant_id, run_id, node_id),
    FOREIGN KEY (tenant_id, run_id) REFERENCES runs(tenant_id, run_id) ON DELETE RESTRICT
) STRICT;

CREATE INDEX idx_nodes_tenant_run
    ON nodes (tenant_id, run_id, created_at_us ASC, node_id ASC);
