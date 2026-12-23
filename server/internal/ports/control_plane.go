// Package ports defines application boundary interfaces and domain-neutral DTOs.
package ports

import (
	"context"
	"errors"

	"github.com/archite-os/archite/server/internal/domain/identity"
)

const (
	// DefaultListRunsLimit is the default page size when ListRunsFilter.Limit <= 0.
	DefaultListRunsLimit = 50
	// MaxListRunsLimit is the maximum page size enforced by ListRuns.
	MaxListRunsLimit = 200
)

var (
	// ErrNotFound indicates a target entity or required parent record does not exist.
	ErrNotFound = errors.New("not found")
	// ErrConflict indicates a uniqueness, primary-key, or CAS precondition conflict.
	ErrConflict = errors.New("conflict")
	// ErrInvalidInput indicates invalid caller parameters or constraint violations.
	ErrInvalidInput = errors.New("invalid input")
)

// RunStatus represents the lifecycle state of a run in the control plane.
type RunStatus string

const (
	RunStatusPending   RunStatus = "pending"
	RunStatusRunning   RunStatus = "running"
	RunStatusCompleted RunStatus = "completed"
	RunStatusFailed    RunStatus = "failed"
	RunStatusCancelled RunStatus = "cancelled"
)

// Valid reports whether s is a recognized RunStatus.
func (s RunStatus) Valid() bool {
	switch s {
	case RunStatusPending, RunStatusRunning, RunStatusCompleted, RunStatusFailed, RunStatusCancelled:
		return true
	default:
		return false
	}
}

// NodeState represents the lifecycle state of a node within a run.
type NodeState string

const (
	NodeStatePending   NodeState = "pending"
	NodeStateRunning   NodeState = "running"
	NodeStateCompleted NodeState = "completed"
	NodeStateFailed    NodeState = "failed"
	NodeStateCancelled NodeState = "cancelled"
	NodeStateSkipped   NodeState = "skipped"
)

// Valid reports whether s is a recognized NodeState.
func (s NodeState) Valid() bool {
	switch s {
	case NodeStatePending, NodeStateRunning, NodeStateCompleted, NodeStateFailed, NodeStateCancelled, NodeStateSkipped:
		return true
	default:
		return false
	}
}

// Run models a persisted control-plane run record.
type Run struct {
	TenantID    identity.TenantID
	RunID       identity.BinaryUUID
	Status      RunStatus
	NextRunSeq  int64
	CreatedAtUs int64
	UpdatedAtUs int64
}

// Node models a persisted control-plane node execution record.
type Node struct {
	TenantID          identity.TenantID
	RunID             identity.BinaryUUID
	NodeID            identity.BinaryUUID
	State             NodeState
	LastAppliedRunSeq int64
	InfraRetries      int64
	CreatedAtUs       int64
	UpdatedAtUs       int64
}

// RunCursor is an opaque keyset pagination cursor ordered by (created_at_us DESC, run_id DESC).
type RunCursor struct {
	CreatedAtUs int64
	RunID       identity.BinaryUUID
}

// CreateRunParams configures CreateRun.
type CreateRunParams struct {
	TenantID    identity.TenantID
	RunID       identity.BinaryUUID
	Status      RunStatus // defaults to RunStatusPending if empty
	NextRunSeq  int64     // defaults to 1 if 0
	CreatedAtUs int64     // defaults to time.Now().UTC().UnixMicro() if 0
	UpdatedAtUs int64     // defaults to CreatedAtUs if 0
}

// ListRunsFilter configures keyset-paginated run listing scoped to a tenant.
type ListRunsFilter struct {
	TenantID identity.TenantID
	Status   *RunStatus
	Cursor   *RunCursor
	Limit    int // <=0 defaults to DefaultListRunsLimit (50); clamped to MaxListRunsLimit (200)
}

// ListRunsPage holds a page of runs and an optional cursor for the next page.
type ListRunsPage struct {
	Runs       []Run
	NextCursor *RunCursor
}

// UpdateRunStatusParams configures UpdateRunStatus with an optional CAS precondition.
type UpdateRunStatusParams struct {
	TenantID       identity.TenantID
	RunID          identity.BinaryUUID
	Status         RunStatus
	ExpectedStatus *RunStatus // optional CAS precondition
	UpdatedAtUs    int64      // defaults to time.Now().UTC().UnixMicro() if 0
}

// UpsertNodeParams configures UpsertNode.
type UpsertNodeParams struct {
	TenantID          identity.TenantID
	RunID             identity.BinaryUUID
	NodeID            identity.BinaryUUID
	State             NodeState
	LastAppliedRunSeq int64
	InfraRetries      int64
	CreatedAtUs       int64 // defaults to time.Now().UTC().UnixMicro() if 0
	UpdatedAtUs       int64 // defaults to CreatedAtUs if 0
}

// ControlPlaneStore defines the tenant-scoped persistence boundary for runs and nodes.
type ControlPlaneStore interface {
	CreateRun(ctx context.Context, params CreateRunParams) (Run, error)
	GetRun(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID) (Run, error)
	ListRuns(ctx context.Context, filter ListRunsFilter) (ListRunsPage, error)
	UpdateRunStatus(ctx context.Context, params UpdateRunStatusParams) (Run, error)
	UpsertNode(ctx context.Context, params UpsertNodeParams) (Node, error)
	ListNodesByRun(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID) ([]Node, error)
	AtomicEmit(ctx context.Context, params AtomicEmitParams) (EmitResult, error)
	ReplayAfter(ctx context.Context, params ReplayAfterParams) ([]Event, error)
	GetOutboxHealth(ctx context.Context, nowUs int64) (OutboxHealth, error)
}
