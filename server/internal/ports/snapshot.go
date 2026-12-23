package ports

import (
	"context"

	"github.com/archite-os/archite/server/internal/domain/identity"
)

const (
	DefaultSnapshotPageSize = 200
	MaxSnapshotPageSize     = 1000
)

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
