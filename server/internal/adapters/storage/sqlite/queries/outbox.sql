-- name: InsertOutboxEvent :exec
INSERT INTO outbox_events (
    event_id,
    tenant_id,
    run_id,
    run_seq,
    event_type,
    payload_bytes,
    status,
    attempts,
    next_attempt_at_us,
    last_error,
    occurred_at_us,
    created_at_us,
    dispatched_at_us
) VALUES (
    sqlc.arg(event_id),
    sqlc.arg(tenant_id),
    sqlc.arg(run_id),
    sqlc.arg(run_seq),
    sqlc.arg(event_type),
    sqlc.arg(payload_bytes),
    sqlc.arg(status),
    sqlc.arg(attempts),
    sqlc.arg(next_attempt_at_us),
    sqlc.arg(last_error),
    sqlc.arg(occurred_at_us),
    sqlc.arg(created_at_us),
    sqlc.arg(dispatched_at_us)
);

-- name: FetchDueOutboxBatch :many
SELECT o.event_id, o.tenant_id, o.run_id, o.run_seq, o.event_type, o.payload_bytes,
       o.status, o.attempts, o.next_attempt_at_us, o.last_error, o.occurred_at_us,
       o.created_at_us, o.dispatched_at_us
FROM outbox_events o
WHERE o.status = 'PENDING'
  AND o.next_attempt_at_us <= sqlc.arg(now_us)
  AND NOT EXISTS (
      SELECT 1 FROM outbox_events earlier
      WHERE earlier.tenant_id = o.tenant_id
        AND earlier.run_id = o.run_id
        AND earlier.status = 'PENDING'
        AND earlier.run_seq < o.run_seq
        AND (earlier.next_attempt_at_us > sqlc.arg(now_us) OR earlier.next_attempt_at_us > o.next_attempt_at_us)
  )
ORDER BY o.next_attempt_at_us ASC, o.tenant_id ASC, o.run_id ASC, o.run_seq ASC
LIMIT sqlc.arg(batch_limit);

-- name: MarkOutboxDispatched :execrows
UPDATE outbox_events
SET status = 'DISPATCHED',
    dispatched_at_us = sqlc.arg(dispatched_at_us),
    last_error = ''
WHERE event_id = sqlc.arg(event_id)
  AND status = 'PENDING';

-- name: RescheduleOutboxRetry :execrows
UPDATE outbox_events
SET attempts = attempts + 1,
    next_attempt_at_us = sqlc.arg(next_attempt_at_us),
    last_error = sqlc.arg(last_error)
WHERE event_id = sqlc.arg(event_id)
  AND status = 'PENDING';

-- name: QuarantineOutboxEvent :execrows
UPDATE outbox_events
SET status = 'QUARANTINED',
    attempts = attempts + 1,
    last_error = sqlc.arg(last_error)
WHERE event_id = sqlc.arg(event_id)
  AND status = 'PENDING';

-- name: HasDueDispatchedOutbox :one
SELECT EXISTS(
    SELECT 1
    FROM outbox_events
    WHERE status = 'DISPATCHED'
      AND dispatched_at_us > 0
      AND dispatched_at_us < sqlc.arg(cutoff_us)
    LIMIT 1
);

-- name: PurgeDispatchedOutbox :execrows
DELETE FROM outbox_events
WHERE event_id IN (
    SELECT d.event_id
    FROM outbox_events d
    WHERE d.status = 'DISPATCHED'
      AND d.dispatched_at_us > 0
      AND d.dispatched_at_us < sqlc.arg(cutoff_us)
    ORDER BY d.dispatched_at_us ASC, d.event_id ASC
    LIMIT sqlc.arg(batch_limit)
);

-- name: GetOutboxHealth :one
SELECT CAST(COUNT(*) AS INTEGER) AS pending_count,
       CAST(COALESCE(MIN(created_at_us), 0) AS INTEGER) AS oldest_pending_created_at_us,
       CAST((SELECT COUNT(*) FROM outbox_events WHERE status = 'QUARANTINED') AS INTEGER) AS quarantined_count
FROM outbox_events
WHERE status = 'PENDING';
