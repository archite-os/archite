-- name: CreateRun :one
INSERT INTO runs (
    tenant_id,
    run_id,
    status,
    next_run_seq,
    created_at_us,
    updated_at_us
) VALUES (
    sqlc.arg(tenant_id),
    sqlc.arg(run_id),
    sqlc.arg(status),
    sqlc.arg(next_run_seq),
    sqlc.arg(created_at_us),
    sqlc.arg(updated_at_us)
)
RETURNING tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us;

-- name: GetRun :one
SELECT tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us
FROM runs
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id);

-- name: UpdateRunStatus :one
UPDATE runs
SET status = sqlc.arg(status),
    updated_at_us = sqlc.arg(updated_at_us)
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
RETURNING tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us;

-- name: UpdateRunStatusIfExpected :one
UPDATE runs
SET status = sqlc.arg(status),
    updated_at_us = sqlc.arg(updated_at_us)
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
  AND status = sqlc.arg(expected_status)
RETURNING tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us;

-- name: ListRunsFirstPage :many
SELECT tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us
FROM runs
WHERE tenant_id = sqlc.arg(tenant_id)
ORDER BY created_at_us DESC, run_id DESC
LIMIT sqlc.arg(row_limit);

-- name: ListRunsFirstPageByStatus :many
SELECT tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us
FROM runs
WHERE tenant_id = sqlc.arg(tenant_id)
  AND status = sqlc.arg(status)
ORDER BY created_at_us DESC, run_id DESC
LIMIT sqlc.arg(row_limit);

-- name: ListRunsAfterCursor :many
SELECT tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us
FROM runs
WHERE tenant_id = sqlc.arg(tenant_id)
  AND (
      created_at_us < sqlc.arg(cursor_created_at_us)
      OR (created_at_us = sqlc.arg(cursor_created_at_us) AND run_id < sqlc.arg(cursor_run_id))
  )
ORDER BY created_at_us DESC, run_id DESC
LIMIT sqlc.arg(row_limit);

-- name: ListRunsAfterCursorByStatus :many
SELECT tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us
FROM runs
WHERE tenant_id = sqlc.arg(tenant_id)
  AND status = sqlc.arg(status)
  AND (
      created_at_us < sqlc.arg(cursor_created_at_us)
      OR (created_at_us = sqlc.arg(cursor_created_at_us) AND run_id < sqlc.arg(cursor_run_id))
  )
ORDER BY created_at_us DESC, run_id DESC
LIMIT sqlc.arg(row_limit);

-- name: AllocNextRunSeq :one
UPDATE runs
SET next_run_seq = next_run_seq + 1,
    updated_at_us = sqlc.arg(updated_at_us)
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
RETURNING tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us;

-- name: GetRunReplayBounds :one
SELECT next_run_seq, min_retained_run_seq
FROM runs
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id);

-- name: CreateRunWithState :one
INSERT INTO runs (
    tenant_id,
    run_id,
    status,
    run_state,
    next_run_seq,
    created_at_us,
    updated_at_us
) VALUES (
    sqlc.arg(tenant_id),
    sqlc.arg(run_id),
    sqlc.arg(status),
    sqlc.arg(run_state),
    sqlc.arg(next_run_seq),
    sqlc.arg(created_at_us),
    sqlc.arg(updated_at_us)
)
RETURNING tenant_id, run_id, status, run_state, next_run_seq, created_at_us, updated_at_us;

-- name: UpdateRunStatusAndState :one
UPDATE runs
SET status = sqlc.arg(status),
    run_state = sqlc.arg(run_state),
    updated_at_us = sqlc.arg(updated_at_us)
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
RETURNING tenant_id, run_id, status, run_state, next_run_seq, created_at_us, updated_at_us;

-- name: UpdateRunStatusAndStateIfExpected :one
UPDATE runs
SET status = sqlc.arg(status),
    run_state = sqlc.arg(run_state),
    updated_at_us = sqlc.arg(updated_at_us)
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
  AND status = sqlc.arg(expected_status)
RETURNING tenant_id, run_id, status, run_state, next_run_seq, created_at_us, updated_at_us;

-- name: AdvanceMinRetainedRunSeq :execrows
UPDATE runs
SET min_retained_run_seq = MAX(min_retained_run_seq, CAST(sqlc.arg(min_retained_run_seq) AS INTEGER))
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id);
