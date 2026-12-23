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

	DefaultSnapshotPageSize = 200
	MaxSnapshotPageSize     = 1000
)

var (
	ErrIdempotencyConflict    = errors.New("idempotency key conflict")
	ErrIdempotencyInProgress  = errors.New("idempotency key in progress")
	ErrRunTerminalNotCancel   = errors.New("run is already in a non-cancellable terminal state")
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

type RunState string

const (
	RunStateQueued           RunState = "QUEUED"
	RunStatePlanning         RunState = "PLANNING"
	RunStateAwaitingHuman    RunState = "AWAITING_HUMAN"
	RunStateRunning          RunState = "RUNNING"
	RunStateVerifying        RunState = "VERIFYING"
	RunStateIntegrating      RunState = "INTEGRATING"
	RunStateFrozenEmergency  RunState = "FROZEN_EMERGENCY"
	RunStateFrozenNeedsRetry RunState = "FROZEN_NEEDS_RETRY"
	RunStateCompleted        RunState = "COMPLETED"
	RunStateFailedTerminal   RunState = "FAILED_TERMINAL"
	RunStateCancelled        RunState = "CANCELLED"
)

type ExecutionTier int32

const (
	ExecutionTierUnspecified ExecutionTier = 0
	ExecutionTierStandard    ExecutionTier = 1
)

type RunSummary struct {
	TenantID          identity.TenantID
	RunID             identity.BinaryUUID
	ScopeID           string
	Objective         string
	State             RunState
	EffectiveTier     ExecutionTier
	NextRunSeq        int64
	MinRetainedRunSeq int64
	CreatedAtUs       int64
	UpdatedAtUs       int64
}

type RunReplayBounds struct {
	NextRunSeq        int64
	MinRetainedRunSeq int64
}

type CreateM3RunParams struct {
	TenantID         identity.TenantID
	RunID            identity.BinaryUUID
	EventID          identity.BinaryUUID
	ScopeID          string
	Objective        string
	EffectiveTier    ExecutionTier
	OccurredAtUs     int64
	ReplayRetention  time.Duration
	MaxOutboxPending int64
	ServerEventBytes []byte
}

type ListRunsSummaryFilter struct {
	TenantID identity.TenantID
	Tier     *ExecutionTier
	ScopeID  string
	States   []RunState
	Cursor   *RunCursor
	Limit    int
}

type ListRunsSummaryPage struct {
	Runs       []RunSummary
	NextCursor *RunCursor
}

type CancelM3RunParams struct {
	TenantID        identity.TenantID
	RunID           identity.BinaryUUID
	Reason          string
	OccurredAtUs    int64
	ReplayRetention time.Duration
	BuildEvent      func(runSeq int64, prevState RunState) (eventID identity.BinaryUUID, serverEventBytes []byte, err error)
}

type CancelM3RunResult struct {
	State           RunState
	SettledAtRunSeq int64
	EventEmitted    bool
}

type RunControlStore interface {
	CreateM3Run(ctx context.Context, params CreateM3RunParams) (RunSummary, error)
	GetRunSummary(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID) (RunSummary, error)
	ListRunsSummary(ctx context.Context, filter ListRunsSummaryFilter) (ListRunsSummaryPage, error)
	CancelM3Run(ctx context.Context, params CancelM3RunParams) (CancelM3RunResult, error)
	GetRunReplayBounds(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID) (RunReplayBounds, error)
}

type SnapshotPage1 struct {
	Summary RunSummary
	Nodes   []Node
	HasMore bool
}

type SnapshotNextPage struct {
	MinRetainedRunSeq int64
	Nodes             []Node
	HasMore           bool
}

type SnapshotStore interface {
	GetSnapshotPage1(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID, limit int) (SnapshotPage1, error)
	GetSnapshotNextPage(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID, afterNodeID identity.BinaryUUID, limit int) (SnapshotNextPage, error)
}
