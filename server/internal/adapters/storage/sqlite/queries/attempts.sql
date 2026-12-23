-- name: CreateAttempt :one
INSERT INTO attempts (
    tenant_id,
    run_id,
    node_id,
    attempt_id,
    state,
    worktree_path,
    exit_code,
    started_at_us,
    ended_at_us
) VALUES (
    sqlc.arg(tenant_id),
    sqlc.arg(run_id),
    sqlc.arg(node_id),
    sqlc.arg(attempt_id),
    sqlc.arg(state),
    sqlc.arg(worktree_path),
    sqlc.arg(exit_code),
    sqlc.arg(started_at_us),
    sqlc.arg(ended_at_us)
)
RETURNING tenant_id, run_id, node_id, attempt_id, state, worktree_path, exit_code, started_at_us, ended_at_us;

-- name: GetAttempt :one
SELECT tenant_id, run_id, node_id, attempt_id, state, worktree_path, exit_code, started_at_us, ended_at_us
FROM attempts
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
  AND node_id = sqlc.arg(node_id)
  AND attempt_id = sqlc.arg(attempt_id);

-- name: ListAttemptsByRun :many
SELECT tenant_id, run_id, node_id, attempt_id, state, worktree_path, exit_code, started_at_us, ended_at_us
FROM attempts
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
ORDER BY started_at_us ASC, attempt_id ASC;

-- name: FinishAttempt :one
UPDATE attempts
SET state = sqlc.arg(state),
    exit_code = sqlc.arg(exit_code),
    ended_at_us = sqlc.arg(ended_at_us)
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
  AND node_id = sqlc.arg(node_id)
  AND attempt_id = sqlc.arg(attempt_id)
  AND state = 'RUNNING'
RETURNING tenant_id, run_id, node_id, attempt_id, state, worktree_path, exit_code, started_at_us, ended_at_us;

-- name: ListOrphanedRunningAttempts :many
SELECT tenant_id, run_id, node_id, attempt_id, state, worktree_path, exit_code, started_at_us, ended_at_us
FROM attempts
WHERE state = 'RUNNING'
ORDER BY started_at_us ASC, attempt_id ASC;

-- name: ListRunningAttemptsByRun :many
SELECT tenant_id, run_id, node_id, attempt_id, state, worktree_path, exit_code, started_at_us, ended_at_us
FROM attempts
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
  AND state = 'RUNNING'
ORDER BY started_at_us ASC, attempt_id ASC;
