-- name: UpsertNode :one
INSERT INTO nodes (
    tenant_id,
    run_id,
    node_id,
    state,
    last_applied_run_seq,
    infra_retries,
    created_at_us,
    updated_at_us
) VALUES (
    sqlc.arg(tenant_id),
    sqlc.arg(run_id),
    sqlc.arg(node_id),
    sqlc.arg(state),
    sqlc.arg(last_applied_run_seq),
    sqlc.arg(infra_retries),
    sqlc.arg(created_at_us),
    sqlc.arg(updated_at_us)
)
ON CONFLICT (tenant_id, run_id, node_id) DO UPDATE SET
    state = excluded.state,
    last_applied_run_seq = excluded.last_applied_run_seq,
    infra_retries = excluded.infra_retries,
    updated_at_us = excluded.updated_at_us
RETURNING tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us, kind;

-- name: ListNodesByRun :many
SELECT tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us, kind
FROM nodes
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
ORDER BY created_at_us ASC, node_id ASC;
