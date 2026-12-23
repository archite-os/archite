-- name: ListNodesPage1 :many
SELECT tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us, kind
FROM nodes
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
ORDER BY node_id ASC
LIMIT sqlc.arg(row_limit);

-- name: ListNodesAfterNodeID :many
SELECT tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us, kind
FROM nodes
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
  AND node_id > sqlc.arg(after_node_id)
ORDER BY node_id ASC
LIMIT sqlc.arg(row_limit);
