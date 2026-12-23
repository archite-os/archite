package ports

import (
	"context"
	"errors"
	"time"

	"github.com/archite-os/archite/server/internal/domain/identity"
)

const (
	MinReplayRetention = 5 * time.Minute
	DefaultReplayLimit = 100
	MaxReplayLimit     = 500
)

var (
	ErrResyncRequired     = errors.New("replay window resync required")
	ErrOutboxBackpressure = errors.New("outbox backpressure limit exceeded")
	ErrPermanent          = errors.New("permanent outbox dispatch error")
)

type OutboxStatus string

const (
	OutboxStatusPending     OutboxStatus = "PENDING"
	OutboxStatusDispatched  OutboxStatus = "DISPATCHED"
	OutboxStatusQuarantined OutboxStatus = "QUARANTINED"
)

func (s OutboxStatus) Valid() bool {
	switch s {
	case OutboxStatusPending, OutboxStatusDispatched, OutboxStatusQuarantined:
		return true
	default:
		return false
	}
}

type Event struct {
	EventID      identity.BinaryUUID
	TenantID     identity.TenantID
	RunID        identity.BinaryUUID
	RunSeq       int64
	EventType    string
	OccurredAtUs int64
	Payload      []byte
}

type OutboxRecord struct {
	Event           Event
	Status          OutboxStatus
	Attempts        int64
	NextAttemptAtUs int64
	LastError       string
	CreatedAtUs     int64
	DispatchedAtUs  int64
}

type OutboxHealth struct {
	PendingCount       int64
	OldestPendingAgeUs int64
	QuarantinedCount   int64
}

type RunMutation struct {
	Create         bool
	Status         RunStatus
	ExpectedStatus *RunStatus
	RunState       RunState
}

type NodeMutation struct {
	NodeID       identity.BinaryUUID
	State        NodeState
	InfraRetries int64
}

type AtomicEmitParams struct {
	TenantID         identity.TenantID
	RunID            identity.BinaryUUID
	EventID          identity.BinaryUUID
	EventType        string
	Payload          []byte
	ServerEventBytes []byte
	OccurredAtUs     int64
	ReplayRetention  time.Duration
	Critical         bool
	MaxOutboxPending int64
	Run              *RunMutation
	Node             *NodeMutation
}

type EmitResult struct {
	Event Event
	Run   Run
	Node  *Node
}

type ReplayAfterParams struct {
	TenantID    identity.TenantID
	RunID       identity.BinaryUUID
	AfterRunSeq int64
	Limit       int
}

type OutboxOutcomeKind uint8

const (
	OutcomeDispatched OutboxOutcomeKind = iota + 1
	OutcomeRetry
	OutcomeQuarantined
)

type OutboxOutcome struct {
	EventID         identity.BinaryUUID
	Kind            OutboxOutcomeKind
	NextAttemptAtUs int64
	DispatchedAtUs  int64
	LastError       string
}

type OutboxStore interface {
	FetchDueOutboxBatch(ctx context.Context, nowUs int64, limit int) ([]OutboxRecord, error)
	ApplyOutboxBatchOutcomes(ctx context.Context, outcomes []OutboxOutcome) error
	GetOutboxHealth(ctx context.Context, nowUs int64) (OutboxHealth, error)
	HasHotWrites() bool
}

type OutboxPurgeStore interface {
	PurgeExpiredReplayBatch(ctx context.Context, nowUs int64, limit int) (int64, error)
	PurgeDispatchedOutboxBatch(ctx context.Context, cutoffUs int64, limit int) (int64, error)
	PurgeExpiredIdempotencyBatch(ctx context.Context, nowUs int64, limit int) (int64, error)
	HasHotWrites() bool
}

type OutboxSink interface {
	Deliver(ctx context.Context, ev Event) error
}

type EventPublisher interface {
	Publish(ev Event) error
}
