package ports

import (
	"context"
	"errors"
	"time"

	"github.com/archite-os/archite/server/internal/domain/identity"
)

const (
	IdempotencyTTL       = 24 * time.Hour
	MaxIdempotencyKeyLen = 256
)

var (
	ErrIdempotencyConflict   = errors.New("idempotency key conflict")
	ErrIdempotencyInProgress = errors.New("idempotency key in progress")
)

type IdempotencyStatus string

const (
	IdempotencyStatusInProgress IdempotencyStatus = "IN_PROGRESS"
	IdempotencyStatusCompleted  IdempotencyStatus = "COMPLETED"
)

type IdempotencyKey struct {
	TenantID       identity.TenantID
	OperatorID     identity.OperatorID
	RPCMethod      string
	IdempotencyKey string
}

type IdempotencyRecord struct {
	Key              IdempotencyKey
	Status           IdempotencyStatus
	RequestJCSSHA256 string
	ResponseBytes    []byte
	CreatedAtUs      int64
	ExpiresAtUs      int64
}

type IdempotentTxParams struct {
	Key              IdempotencyKey
	RequestJCSSHA256 string
	NowUs            int64
	TTL              time.Duration // <= 0 defaults to IdempotencyTTL (24h).
}

type IdempotentTxResult struct {
	Replayed      bool
	ResponseBytes []byte
}

// IdempotencyStore persists RPC idempotency keys and executes handlers atomically with COMPLETED writes.
type IdempotencyStore interface {
	GetIdempotencyKey(ctx context.Context, key IdempotencyKey) (IdempotencyRecord, error)
	// ExecuteIdempotent runs fn inside an atomic write transaction and invokes postCommit strictly after commit when !Replayed.
	ExecuteIdempotent(
		ctx context.Context,
		params IdempotentTxParams,
		fn func(txCtx context.Context) (responseBytes []byte, postCommit func(), err error),
	) (IdempotentTxResult, error)
}
