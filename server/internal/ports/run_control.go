package ports

import (
	"context"
	"errors"
	"time"

	"github.com/archite-os/archite/server/internal/domain/identity"
)

var ErrRunTerminalNotCancel = errors.New("run is already in a non-cancellable terminal state")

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

func (s RunState) Valid() bool {
	switch s {
	case RunStateQueued,
		RunStatePlanning,
		RunStateAwaitingHuman,
		RunStateRunning,
		RunStateVerifying,
		RunStateIntegrating,
		RunStateFrozenEmergency,
		RunStateFrozenNeedsRetry,
		RunStateCompleted,
		RunStateFailedTerminal,
		RunStateCancelled:
		return true
	default:
		return false
	}
}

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
	AdapterID         string
	RepoPath          string
	BaseRef           string
	BaseSHA           string
	CreatedAtUs       int64
	UpdatedAtUs       int64
}

type RunReplayBounds struct {
	NextRunSeq        int64
	MinRetainedRunSeq int64
}

type CreateRunSummaryParams struct {
	TenantID         identity.TenantID
	RunID            identity.BinaryUUID
	EventID          identity.BinaryUUID
	ScopeID          string
	Objective        string
	EffectiveTier    ExecutionTier
	AdapterID        string
	RepoPath         string
	BaseRef          string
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

type CancelRunParams struct {
	TenantID        identity.TenantID
	RunID           identity.BinaryUUID
	Reason          string
	OccurredAtUs    int64
	ReplayRetention time.Duration
	BuildEvent      func(runSeq int64, prevState RunState) (eventID identity.BinaryUUID, serverEventBytes []byte, err error)
}

type CancelRunResult struct {
	State           RunState
	SettledAtRunSeq int64
	EventEmitted    bool
}

type RunControlStore interface {
	CreateRunSummary(ctx context.Context, params CreateRunSummaryParams) (RunSummary, error)
	GetRunSummary(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID) (RunSummary, error)
	ListRunsSummary(ctx context.Context, filter ListRunsSummaryFilter) (ListRunsSummaryPage, error)
	CancelRun(ctx context.Context, params CancelRunParams) (CancelRunResult, error)
	GetRunReplayBounds(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID) (RunReplayBounds, error)
}
