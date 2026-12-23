-- name: GetIdempotencyKey :one
SELECT tenant_id, operator_id, rpc_method, idempotency_key, status, request_jcs_sha256, response_bytes, created_at_us, expires_at_us
FROM rpc_idempotency_keys
WHERE tenant_id = sqlc.arg(tenant_id)
  AND operator_id = sqlc.arg(operator_id)
  AND rpc_method = sqlc.arg(rpc_method)
  AND idempotency_key = sqlc.arg(idempotency_key);

-- name: UpsertCompletedIdempotencyKey :execrows
INSERT INTO rpc_idempotency_keys (
    tenant_id,
    operator_id,
    rpc_method,
    idempotency_key,
    status,
    request_jcs_sha256,
    response_bytes,
    created_at_us,
    expires_at_us
) VALUES (
    sqlc.arg(tenant_id),
    sqlc.arg(operator_id),
    sqlc.arg(rpc_method),
    sqlc.arg(idempotency_key),
    'COMPLETED',
    sqlc.arg(request_jcs_sha256),
    sqlc.arg(response_bytes),
    sqlc.arg(created_at_us),
    sqlc.arg(expires_at_us)
)
ON CONFLICT (tenant_id, operator_id, rpc_method, idempotency_key) DO UPDATE SET
    status = 'COMPLETED',
    request_jcs_sha256 = excluded.request_jcs_sha256,
    response_bytes = excluded.response_bytes,
    created_at_us = excluded.created_at_us,
    expires_at_us = excluded.expires_at_us
WHERE rpc_idempotency_keys.expires_at_us <= excluded.created_at_us;

-- name: HasExpiredIdempotencyKeys :one
SELECT EXISTS(
    SELECT 1
    FROM rpc_idempotency_keys
    WHERE expires_at_us < sqlc.arg(now_us)
    LIMIT 1
);

-- name: PurgeExpiredIdempotencyBatch :execrows
DELETE FROM rpc_idempotency_keys
WHERE rowid IN (
    SELECT k.rowid
    FROM rpc_idempotency_keys k
    WHERE k.expires_at_us < sqlc.arg(now_us)
    ORDER BY k.expires_at_us ASC
    LIMIT sqlc.arg(batch_limit)
);
