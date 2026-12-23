-- name: InsertLogChunk :one
INSERT INTO log_chunks (
    tenant_id,
    run_id,
    node_id,
    attempt_id,
    log_seq,
    run_seq,
    stream,
    raw_len,
    segment_rel_path,
    byte_offset,
    compressed_len,
    created_at_us,
    retained_until_us
) VALUES (
    sqlc.arg(tenant_id),
    sqlc.arg(run_id),
    sqlc.arg(node_id),
    sqlc.arg(attempt_id),
    sqlc.arg(log_seq),
    sqlc.arg(run_seq),
    sqlc.arg(stream),
    sqlc.arg(raw_len),
    sqlc.arg(segment_rel_path),
    sqlc.arg(byte_offset),
    sqlc.arg(compressed_len),
    sqlc.arg(created_at_us),
    sqlc.arg(retained_until_us)
)
RETURNING tenant_id, run_id, node_id, attempt_id, log_seq, run_seq, stream, raw_len, segment_rel_path, byte_offset, compressed_len, created_at_us, retained_until_us;

-- name: ListLogChunksAfter :many
SELECT tenant_id, run_id, node_id, attempt_id, log_seq, run_seq, stream, raw_len, segment_rel_path, byte_offset, compressed_len, created_at_us, retained_until_us
FROM log_chunks
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
  AND log_seq > sqlc.arg(after_log_seq)
  AND (CAST(sqlc.arg(filter_node) AS INTEGER) = 0 OR node_id = sqlc.arg(node_id))
  AND (CAST(sqlc.arg(filter_attempt) AS INTEGER) = 0 OR attempt_id = sqlc.arg(attempt_id))
ORDER BY log_seq ASC
LIMIT sqlc.arg(row_limit);

-- name: SelectExpiredLogChunksBatch :many
SELECT tenant_id, run_id, log_seq, segment_rel_path
FROM log_chunks
WHERE retained_until_us < sqlc.arg(now_us)
ORDER BY retained_until_us ASC, tenant_id ASC, run_id ASC, log_seq ASC
LIMIT sqlc.arg(batch_limit);

-- name: DeleteLogChunk :execrows
DELETE FROM log_chunks
WHERE tenant_id = sqlc.arg(tenant_id)
  AND run_id = sqlc.arg(run_id)
  AND log_seq = sqlc.arg(log_seq);

-- name: PurgeExpiredLogChunks :execrows
DELETE FROM log_chunks
WHERE rowid IN (
    SELECT lc.rowid
    FROM log_chunks lc
    WHERE lc.retained_until_us < sqlc.arg(now_us)
    ORDER BY lc.retained_until_us ASC
    LIMIT sqlc.arg(batch_limit)
);

-- name: CountLogChunksBySegment :one
SELECT CAST(COUNT(*) AS INTEGER) AS chunk_count
FROM log_chunks
WHERE segment_rel_path = sqlc.arg(segment_rel_path);
