-- name: InsertReplayEvent :exec
INSERT INTO run_events_replay (
    tenant_id,
    run_id,
    run_seq,
    event_id,
    event_type,
    server_event_bytes,
    recorded_at_us,
    retain_until_us
) VALUES (
    sqlc.arg(tenant_id),
    sqlc.arg(run_id),
    sqlc.arg(run_seq),
    sqlc.arg(event_id),
    sqlc.arg(event_type),
    sqlc.arg(server_event_bytes),
    sqlc.arg(recorded_at_us),
    sqlc.arg(retain_until_us)
);

-- name: FetchReplayAfter :many
SELECT tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us
FROM run_events_replay
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
  AND run_seq > sqlc.arg(after_run_seq)
ORDER BY run_seq ASC
LIMIT sqlc.arg(row_limit);

-- name: SelectExpiredReplayBatch :many
SELECT tenant_id, run_id, run_seq, event_id, event_type, server_event_bytes, recorded_at_us, retain_until_us
FROM run_events_replay
WHERE retain_until_us < sqlc.arg(now_us)
ORDER BY retain_until_us ASC, tenant_id ASC, run_id ASC, run_seq ASC
LIMIT sqlc.arg(batch_limit);

-- name: DeleteReplayEvent :execrows
DELETE FROM run_events_replay
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
  AND run_seq = sqlc.arg(run_seq);
