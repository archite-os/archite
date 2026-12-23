package ports

import (
	"context"

	"github.com/archite-os/archite/server/internal/domain/identity"
)

const MaxLogChunkBytes = 64 * 1024

type AdapterExecRequest struct {
	Prompt       string
	WorktreePath string
}

type CompiledCommand struct {
	Argv    []string
	Env     []string
	Workdir string
}

type CLIAdapterRegistry interface {
	Compile(ctx context.Context, adapterID string, req AdapterExecRequest) (CompiledCommand, error)
	VerifyBinary(ctx context.Context, adapterID string) error
}

type WorktreeInfo struct {
	Path    string
	BaseSHA string
}

type WorktreeManager interface {
	CreateWorktree(ctx context.Context, repoPath string, runID identity.BinaryUUID, baseRef string) (WorktreeInfo, error)
	DiffStat(ctx context.Context, worktreePath, baseSHA string) (string, error)
	Diff(ctx context.Context, worktreePath, baseSHA string) (string, error)
	RemoveWorktree(ctx context.Context, repoPath, worktreePath string) error
}

type LogStreamName string

const (
	LogStreamStdout   LogStreamName = "stdout"
	LogStreamStderr   LogStreamName = "stderr"
	LogStreamVerifier LogStreamName = "verifier"
)

func (s LogStreamName) Valid() bool {
	switch s {
	case LogStreamStdout, LogStreamStderr, LogStreamVerifier:
		return true
	default:
		return false
	}
}

type LogChunk struct {
	TenantID    identity.TenantID
	RunID       identity.BinaryUUID
	NodeID      identity.BinaryUUID
	AttemptID   identity.BinaryUUID
	RunSeq      int64
	LogSeq      int64
	Stream      LogStreamName
	Data        []byte
	CreatedAtUs int64
}

type LogPutResult struct {
	FirstLogSeq int64
	LastLogSeq  int64
	RunSeq      int64
	Chunks      []LogChunk
}

type LogFilter struct {
	TenantID    identity.TenantID
	RunID       identity.BinaryUUID
	NodeID      *identity.BinaryUUID
	AttemptID   *identity.BinaryUUID
	AfterLogSeq int64
	Limit       int
}

type LogSubscription interface {
	Chunks() <-chan LogChunk
	Resync() <-chan struct{}
	Close()
}

type LogStore interface {
	PutChunk(ctx context.Context, chunk LogChunk) (LogPutResult, error)
	OpenStream(ctx context.Context, filter LogFilter) ([]LogChunk, error)
	Subscribe(tenantID identity.TenantID, runID identity.BinaryUUID) (LogSubscription, error)
	PurgeExpired(ctx context.Context, nowUs int64, batchSize int) (int64, error)
}

type LogChunkRecord struct {
	TenantID        identity.TenantID
	RunID           identity.BinaryUUID
	NodeID          identity.BinaryUUID
	AttemptID       identity.BinaryUUID
	LogSeq          int64
	RunSeq          int64
	Stream          LogStreamName
	RawLen          int64
	SegmentRelPath  string
	ByteOffset      int64
	CompressedLen   int64
	CreatedAtUs     int64
	RetainedUntilUs int64
}

type AppendLogChunkRecordParams struct {
	TenantID        identity.TenantID
	RunID           identity.BinaryUUID
	NodeID          identity.BinaryUUID
	AttemptID       identity.BinaryUUID
	Stream          LogStreamName
	RawLen          int64
	SegmentRelPath  string
	ByteOffset      int64
	CompressedLen   int64
	CreatedAtUs     int64
	RetainedUntilUs int64
}

type LogChunkIndexStore interface {
	AppendLogChunkRecord(ctx context.Context, params AppendLogChunkRecordParams) (LogChunkRecord, error)
	ListLogChunkRecordsAfter(ctx context.Context, filter LogFilter) ([]LogChunkRecord, error)
	PurgeExpiredLogChunkRecords(ctx context.Context, nowUs int64, batchSize int) (deleted int64, unreferencedSegments []string, err error)
}

type AttemptState string

const (
	AttemptStateRunning     AttemptState = "RUNNING"
	AttemptStateCompleted   AttemptState = "COMPLETED"
	AttemptStateFailed      AttemptState = "FAILED"
	AttemptStateCancelled   AttemptState = "CANCELLED"
	AttemptStateInterrupted AttemptState = "INTERRUPTED"
)

func (s AttemptState) Valid() bool {
	switch s {
	case AttemptStateRunning, AttemptStateCompleted, AttemptStateFailed, AttemptStateCancelled, AttemptStateInterrupted:
		return true
	default:
		return false
	}
}

type ExecutionAttempt struct {
	TenantID     identity.TenantID
	RunID        identity.BinaryUUID
	NodeID       identity.BinaryUUID
	AttemptID    identity.BinaryUUID
	State        AttemptState
	WorktreePath string
	ExitCode     *int32
	StartedAtUs  int64
	EndedAtUs    int64
}

type CreateAttemptParams struct {
	TenantID     identity.TenantID
	RunID        identity.BinaryUUID
	NodeID       identity.BinaryUUID
	AttemptID    identity.BinaryUUID
	WorktreePath string
	StartedAtUs  int64
}

type FinishAttemptParams struct {
	TenantID  identity.TenantID
	RunID     identity.BinaryUUID
	NodeID    identity.BinaryUUID
	AttemptID identity.BinaryUUID
	State     AttemptState
	ExitCode  *int32
	EndedAtUs int64
}

type AttemptStore interface {
	CreateAttempt(ctx context.Context, params CreateAttemptParams) (ExecutionAttempt, error)
	FinishAttempt(ctx context.Context, params FinishAttemptParams) (ExecutionAttempt, error)
	GetAttempt(ctx context.Context, tenantID identity.TenantID, runID, nodeID, attemptID identity.BinaryUUID) (ExecutionAttempt, error)
	ListAttemptsByRun(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID) ([]ExecutionAttempt, error)
	ListOrphanedRunningAttempts(ctx context.Context) ([]ExecutionAttempt, error)
	ListRunningAttemptsByRun(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID) ([]ExecutionAttempt, error)
}

type ExecutionRunStore interface {
	SetRunBaseSHA(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID, baseSHA string, updatedAtUs int64) error
	ListQueuedDispatchableRuns(ctx context.Context) ([]RunSummary, error)
	ListOrphanedRunningRuns(ctx context.Context) ([]RunSummary, error)
}

type RunDispatcher interface {
	Wakeup(runID identity.BinaryUUID)
	CancelActive(runID identity.BinaryUUID)
}
