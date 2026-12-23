-- name: CreateRunSummary :one
INSERT INTO runs (
    tenant_id,
    run_id,
    status,
    run_state,
    scope_id,
    objective,
    effective_tier,
    next_run_seq,
    min_retained_run_seq,
    created_at_us,
    updated_at_us
) VALUES (
    sqlc.arg(tenant_id),
    sqlc.arg(run_id),
    'pending',
    'QUEUED',
    sqlc.arg(scope_id),
    sqlc.arg(objective),
    sqlc.arg(effective_tier),
    2,
    1,
    sqlc.arg(created_at_us),
    sqlc.arg(updated_at_us)
)
RETURNING tenant_id, run_id, scope_id, objective, status, run_state, effective_tier, next_run_seq, min_retained_run_seq, created_at_us, updated_at_us;

-- name: GetRunSummary :one
SELECT tenant_id, run_id, scope_id, objective, status, run_state, effective_tier, next_run_seq, min_retained_run_seq, created_at_us, updated_at_us
FROM runs
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id);

-- name: CancelRunTransition :one
UPDATE runs
SET status = 'cancelled',
    run_state = 'CANCELLED',
    next_run_seq = next_run_seq + 1,
    updated_at_us = sqlc.arg(updated_at_us)
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
RETURNING tenant_id, run_id, scope_id, objective, status, run_state, effective_tier, next_run_seq, min_retained_run_seq, created_at_us, updated_at_us;

-- name: ListRunsSummaryFirstPage :many
SELECT tenant_id, run_id, scope_id, objective, status, run_state, effective_tier, next_run_seq, min_retained_run_seq, created_at_us, updated_at_us
FROM runs
WHERE tenant_id = sqlc.arg(tenant_id)
  AND (CAST(sqlc.arg(filter_tier) AS INTEGER) = 0 OR effective_tier = CAST(sqlc.arg(tier_value) AS INTEGER))
  AND (CAST(sqlc.arg(filter_scope) AS INTEGER) = 0 OR scope_id = CAST(sqlc.arg(scope_id) AS TEXT))
  AND (
      CAST(sqlc.arg(filter_states) AS INTEGER) = 0
      OR COALESCE(
          NULLIF(run_state, ''),
          CASE status
              WHEN 'pending' THEN 'QUEUED'
              WHEN 'running' THEN 'RUNNING'
              WHEN 'completed' THEN 'COMPLETED'
              WHEN 'failed' THEN 'FAILED_TERMINAL'
              WHEN 'cancelled' THEN 'CANCELLED'
          END
      ) IN (SELECT value FROM json_each(CAST(sqlc.arg(states_json) AS TEXT)))
  )
ORDER BY created_at_us DESC, run_id DESC
LIMIT sqlc.arg(row_limit);

-- name: ListRunsSummaryAfterCursor :many
SELECT tenant_id, run_id, scope_id, objective, status, run_state, effective_tier, next_run_seq, min_retained_run_seq, created_at_us, updated_at_us
FROM runs
WHERE tenant_id = sqlc.arg(tenant_id)
  AND (CAST(sqlc.arg(filter_tier) AS INTEGER) = 0 OR effective_tier = CAST(sqlc.arg(tier_value) AS INTEGER))
  AND (CAST(sqlc.arg(filter_scope) AS INTEGER) = 0 OR scope_id = CAST(sqlc.arg(scope_id) AS TEXT))
  AND (
      CAST(sqlc.arg(filter_states) AS INTEGER) = 0
      OR COALESCE(
          NULLIF(run_state, ''),
          CASE status
              WHEN 'pending' THEN 'QUEUED'
              WHEN 'running' THEN 'RUNNING'
              WHEN 'completed' THEN 'COMPLETED'
              WHEN 'failed' THEN 'FAILED_TERMINAL'
              WHEN 'cancelled' THEN 'CANCELLED'
          END
      ) IN (SELECT value FROM json_each(CAST(sqlc.arg(states_json) AS TEXT)))
  )
  AND (
      created_at_us < sqlc.arg(cursor_created_at_us)
      OR (created_at_us = sqlc.arg(cursor_created_at_us) AND run_id < sqlc.arg(cursor_run_id))
  )
ORDER BY created_at_us DESC, run_id DESC
LIMIT sqlc.arg(row_limit);
