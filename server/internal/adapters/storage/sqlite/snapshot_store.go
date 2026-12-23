package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/sqlcgen"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

var _ ports.SnapshotStore = (*ControlPlaneStore)(nil)

func (s *ControlPlaneStore) GetSnapshotPage1(
	ctx context.Context,
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
	limit int,
) (ports.SnapshotPage1, error) {
	if s == nil || s.db == nil {
		return ports.SnapshotPage1{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(tenantID); err != nil {
		return ports.SnapshotPage1{}, err
	}
	if err := validateBinaryUUID("run_id", runID); err != nil {
		return ports.SnapshotPage1{}, err
	}
	limit = normalizeSnapshotPageLimit(limit)

	// Single read-only TX pins one WAL snapshot across run summary and page-1 nodes.
	tx, err := s.db.Reader().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return ports.SnapshotPage1{}, fmt.Errorf("begin read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	q := sqlcgen.New(tx)
	runRow, err := q.GetRunSummary(ctx, sqlcgen.GetRunSummaryParams{
		TenantID: tenantID,
		RunID:    runID,
	})
	if err != nil {
		return ports.SnapshotPage1{}, mapSQLiteError(err)
	}
	summary, err := toPortRunSummary(
		runRow.TenantID,
		runRow.RunID,
		runRow.ScopeID,
		runRow.Objective,
		runRow.Status,
		runRow.RunState,
		runRow.EffectiveTier,
		runRow.NextRunSeq,
		runRow.MinRetainedRunSeq,
		runRow.CreatedAtUs,
		runRow.UpdatedAtUs,
	)
	if err != nil {
		return ports.SnapshotPage1{}, err
	}

	rows, err := q.ListNodesPage1(ctx, sqlcgen.ListNodesPage1Params{
		TenantID: tenantID,
		RunID:    runID,
		RowLimit: int64(limit) + 1,
	})
	if err != nil {
		return ports.SnapshotPage1{}, mapSQLiteError(err)
	}

	hasMore := len(rows) > limit
	if hasMore {
		rows = rows[:limit]
	}
	nodes := make([]ports.Node, len(rows))
	for i, row := range rows {
		nodes[i] = toPortNode(row)
	}

	if err := tx.Commit(); err != nil {
		return ports.SnapshotPage1{}, fmt.Errorf("commit read tx: %w", err)
	}
	return ports.SnapshotPage1{
		Summary: summary,
		Nodes:   nodes,
		HasMore: hasMore,
	}, nil
}

func (s *ControlPlaneStore) GetSnapshotNextPage(
	ctx context.Context,
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
	afterNodeID identity.BinaryUUID,
	limit int,
) (ports.SnapshotNextPage, error) {
	if s == nil || s.db == nil {
		return ports.SnapshotNextPage{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(tenantID); err != nil {
		return ports.SnapshotNextPage{}, err
	}
	if err := validateBinaryUUID("run_id", runID); err != nil {
		return ports.SnapshotNextPage{}, err
	}
	if err := validateBinaryUUID("after_node_id", afterNodeID); err != nil {
		return ports.SnapshotNextPage{}, err
	}
	limit = normalizeSnapshotPageLimit(limit)

	tx, err := s.db.Reader().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return ports.SnapshotNextPage{}, fmt.Errorf("begin read tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	q := sqlcgen.New(tx)
	bounds, err := q.GetRunReplayBounds(ctx, sqlcgen.GetRunReplayBoundsParams{
		TenantID: tenantID,
		RunID:    runID,
	})
	if err != nil {
		return ports.SnapshotNextPage{}, mapSQLiteError(err)
	}

	rows, err := q.ListNodesAfterNodeID(ctx, sqlcgen.ListNodesAfterNodeIDParams{
		TenantID:    tenantID,
		RunID:       runID,
		AfterNodeID: afterNodeID,
		RowLimit:    int64(limit) + 1,
	})
	if err != nil {
		return ports.SnapshotNextPage{}, mapSQLiteError(err)
	}

	hasMore := len(rows) > limit
	if hasMore {
		rows = rows[:limit]
	}
	nodes := make([]ports.Node, len(rows))
	for i, row := range rows {
		nodes[i] = toPortNode(row)
	}

	if err := tx.Commit(); err != nil {
		return ports.SnapshotNextPage{}, fmt.Errorf("commit read tx: %w", err)
	}
	return ports.SnapshotNextPage{
		MinRetainedRunSeq: bounds.MinRetainedRunSeq,
		Nodes:             nodes,
		HasMore:           hasMore,
	}, nil
}

func normalizeSnapshotPageLimit(limit int) int {
	if limit <= 0 {
		return ports.DefaultSnapshotPageSize
	}
	if limit > ports.MaxSnapshotPageSize {
		return ports.MaxSnapshotPageSize
	}
	return limit
}
