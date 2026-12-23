package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/sqlcgen"
	"github.com/archite-os/archite/server/internal/ports"
)

var _ ports.IdempotencyStore = (*ControlPlaneStore)(nil)

type txContextKey struct{}

func withTx(ctx context.Context, tx *sql.Tx) context.Context {
	return context.WithValue(ctx, txContextKey{}, tx)
}

func txFromContext(ctx context.Context) (*sql.Tx, bool) {
	if ctx == nil {
		return nil, false
	}
	tx, ok := ctx.Value(txContextKey{}).(*sql.Tx)
	return tx, ok && tx != nil
}

// InWriteTx executes fn inside the active write transaction from ctx or opens a new WithWriteTx.
func (s *ControlPlaneStore) InWriteTx(ctx context.Context, fn func(ctx context.Context, tx *sql.Tx) error) error {
	if s == nil || s.db == nil {
		return errors.New("sqlite control plane store db must not be nil")
	}
	if fn == nil {
		return errors.New("sqlite write tx callback must not be nil")
	}
	if tx, ok := txFromContext(ctx); ok {
		return fn(ctx, tx)
	}
	return s.db.WithWriteTx(ctx, fn)
}

func (s *ControlPlaneStore) GetIdempotencyKey(ctx context.Context, key ports.IdempotencyKey) (ports.IdempotencyRecord, error) {
	if s == nil || s.db == nil {
		return ports.IdempotencyRecord{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateIdempotencyKey(key); err != nil {
		return ports.IdempotencyRecord{}, err
	}

	var dbtx sqlcgen.DBTX = s.db.Reader()
	if tx, ok := txFromContext(ctx); ok {
		dbtx = tx
	}
	row, err := sqlcgen.New(dbtx).GetIdempotencyKey(ctx, sqlcgen.GetIdempotencyKeyParams{
		TenantID:       key.TenantID,
		OperatorID:     key.OperatorID,
		RpcMethod:      key.RPCMethod,
		IdempotencyKey: key.IdempotencyKey,
	})
	if err != nil {
		return ports.IdempotencyRecord{}, mapSQLiteError(err)
	}
	return toPortIdempotencyRecord(row), nil
}

func (s *ControlPlaneStore) ExecuteIdempotent(
	ctx context.Context,
	params ports.IdempotentTxParams,
	fn func(txCtx context.Context) (responseBytes []byte, postCommit func(), err error),
) (ports.IdempotentTxResult, error) {
	if s == nil || s.db == nil {
		return ports.IdempotentTxResult{}, errors.New("sqlite control plane store db must not be nil")
	}
	if fn == nil {
		return ports.IdempotentTxResult{}, errors.New("idempotent tx callback must not be nil")
	}
	if err := validateIdempotencyKey(params.Key); err != nil {
		return ports.IdempotentTxResult{}, err
	}
	if len(params.RequestJCSSHA256) != 64 {
		return ports.IdempotentTxResult{}, fmt.Errorf("%w: request_jcs_sha256 must be 64 hex chars", ports.ErrInvalidInput)
	}

	ttl := params.TTL
	if ttl <= 0 {
		ttl = ports.IdempotencyTTL
	}
	nowUs := params.NowUs
	if nowUs <= 0 {
		nowUs = time.Now().UTC().UnixMicro()
	}
	expiresAtUs := nowUs + ttl.Microseconds()

	var result ports.IdempotentTxResult
	var postCommit func()

	err := s.db.WithWriteTx(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		q := sqlcgen.New(tx)
		existing, getErr := q.GetIdempotencyKey(txCtx, sqlcgen.GetIdempotencyKeyParams{
			TenantID:       params.Key.TenantID,
			OperatorID:     params.Key.OperatorID,
			RpcMethod:      params.Key.RPCMethod,
			IdempotencyKey: params.Key.IdempotencyKey,
		})
		switch {
		case getErr == nil:
			if existing.ExpiresAtUs > nowUs {
				if existing.Status == string(ports.IdempotencyStatusInProgress) {
					return ports.ErrIdempotencyInProgress
				}
				if existing.RequestJcsSha256 != params.RequestJCSSHA256 {
					return ports.ErrIdempotencyConflict
				}
				if existing.Status == string(ports.IdempotencyStatusCompleted) {
					result = ports.IdempotentTxResult{
						Replayed:      true,
						ResponseBytes: nonNilCopy(existing.ResponseBytes),
					}
					return nil
				}
			}
		case !errors.Is(getErr, sql.ErrNoRows):
			return mapSQLiteError(getErr)
		}

		respBytes, pc, fnErr := fn(withTx(txCtx, tx))
		if fnErr != nil {
			return fnErr
		}

		respCopy := nonNilCopy(respBytes)
		rows, upsertErr := q.UpsertCompletedIdempotencyKey(txCtx, sqlcgen.UpsertCompletedIdempotencyKeyParams{
			TenantID:         params.Key.TenantID,
			OperatorID:       params.Key.OperatorID,
			RpcMethod:        params.Key.RPCMethod,
			IdempotencyKey:   params.Key.IdempotencyKey,
			RequestJcsSha256: params.RequestJCSSHA256,
			ResponseBytes:    respCopy,
			CreatedAtUs:      nowUs,
			ExpiresAtUs:      expiresAtUs,
		})
		if upsertErr != nil {
			return mapSQLiteError(upsertErr)
		}
		if rows == 0 {
			return ports.ErrIdempotencyConflict
		}

		postCommit = pc
		result = ports.IdempotentTxResult{
			Replayed:      false,
			ResponseBytes: nonNilCopy(respCopy),
		}
		return nil
	})
	if err != nil {
		return ports.IdempotentTxResult{}, err
	}

	if !result.Replayed && postCommit != nil {
		postCommit()
	}
	return result, nil
}

func (s *ControlPlaneStore) PurgeExpiredIdempotencyBatch(ctx context.Context, nowUs int64, limit int) (int64, error) {
	if s == nil || s.db == nil {
		return 0, errors.New("sqlite control plane store db must not be nil")
	}
	if nowUs <= 0 {
		nowUs = time.Now().UTC().UnixMicro()
	}
	if limit <= 0 {
		limit = ports.DefaultReplayLimit
	}
	if limit > ports.MaxReplayLimit {
		limit = ports.MaxReplayLimit
	}

	// Peek on reader pool so idle purge ticks acquire zero writer lock.
	hasExpired, err := sqlcgen.New(s.db.Reader()).HasExpiredIdempotencyKeys(ctx, nowUs)
	if err != nil {
		return 0, mapSQLiteError(err)
	}
	if !hasExpired {
		return 0, nil
	}

	var deleted int64
	err = s.db.WithBackgroundWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		n, err := sqlcgen.New(tx).PurgeExpiredIdempotencyBatch(ctx, sqlcgen.PurgeExpiredIdempotencyBatchParams{
			NowUs:      nowUs,
			BatchLimit: int64(limit),
		})
		if err != nil {
			return mapSQLiteError(err)
		}
		deleted = n
		return nil
	})
	if err != nil {
		return 0, err
	}
	return deleted, nil
}

func validateIdempotencyKey(key ports.IdempotencyKey) error {
	if err := validateTenantID(key.TenantID); err != nil {
		return err
	}
	if err := validateBinaryUUID("operator_id", key.OperatorID.BinaryUUID()); err != nil {
		return err
	}
	if strings.TrimSpace(key.RPCMethod) == "" {
		return fmt.Errorf("%w: rpc_method must not be empty", ports.ErrInvalidInput)
	}
	if strings.TrimSpace(key.IdempotencyKey) == "" || len(key.IdempotencyKey) > ports.MaxIdempotencyKeyLen {
		return fmt.Errorf("%w: idempotency_key must be 1..%d non-blank chars", ports.ErrInvalidInput, ports.MaxIdempotencyKeyLen)
	}
	return nil
}

func toPortIdempotencyRecord(row sqlcgen.RpcIdempotencyKey) ports.IdempotencyRecord {
	var respBytes []byte
	if row.ResponseBytes != nil {
		respBytes = nonNilCopy(row.ResponseBytes)
	}
	return ports.IdempotencyRecord{
		Key: ports.IdempotencyKey{
			TenantID:       row.TenantID,
			OperatorID:     row.OperatorID,
			RPCMethod:      row.RpcMethod,
			IdempotencyKey: row.IdempotencyKey,
		},
		Status:           ports.IdempotencyStatus(row.Status),
		RequestJCSSHA256: row.RequestJcsSha256,
		ResponseBytes:    respBytes,
		CreatedAtUs:      row.CreatedAtUs,
		ExpiresAtUs:      row.ExpiresAtUs,
	}
}
