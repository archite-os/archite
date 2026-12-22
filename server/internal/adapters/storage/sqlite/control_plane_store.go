package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	modernsqlite "modernc.org/sqlite"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/sqlcgen"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

const (
	sqliteConstraintCheck      = 275
	sqliteConstraintForeignKey = 787
	sqliteConstraintPrimaryKey = 1555
	sqliteConstraintUnique     = 2067
)

var _ ports.ControlPlaneStore = (*ControlPlaneStore)(nil)

// ControlPlaneStore implements ports.ControlPlaneStore backed by SQLite and sqlcgen.
type ControlPlaneStore struct {
	db *DB
}

// NewControlPlaneStore constructs a SQLite-backed ControlPlaneStore.
func NewControlPlaneStore(db *DB) *ControlPlaneStore {
	return &ControlPlaneStore{db: db}
}

func (s *ControlPlaneStore) CreateRun(ctx context.Context, params ports.CreateRunParams) (ports.Run, error) {
	if s == nil || s.db == nil {
		return ports.Run{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(params.TenantID); err != nil {
		return ports.Run{}, err
	}
	if err := validateBinaryUUID("run_id", params.RunID); err != nil {
		return ports.Run{}, err
	}

	status := params.Status
	if status == "" {
		status = ports.RunStatusPending
	} else if !status.Valid() {
		return ports.Run{}, fmt.Errorf("%w: invalid run status %q", ports.ErrInvalidInput, status)
	}

	if params.NextRunSeq < 0 {
		return ports.Run{}, fmt.Errorf("%w: next_run_seq must be >= 0", ports.ErrInvalidInput)
	}
	nextRunSeq := params.NextRunSeq
	if nextRunSeq == 0 {
		nextRunSeq = 1
	}

	if params.CreatedAtUs < 0 {
		return ports.Run{}, fmt.Errorf("%w: created_at_us must be >= 0", ports.ErrInvalidInput)
	}
	createdAtUs := params.CreatedAtUs
	if createdAtUs == 0 {
		createdAtUs = time.Now().UTC().UnixMicro()
	}

	if params.UpdatedAtUs < 0 {
		return ports.Run{}, fmt.Errorf("%w: updated_at_us must be >= 0", ports.ErrInvalidInput)
	}
	updatedAtUs := params.UpdatedAtUs
	if updatedAtUs == 0 {
		updatedAtUs = createdAtUs
	}

	var row sqlcgen.Run
	err := s.db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		created, err := sqlcgen.New(tx).CreateRun(ctx, sqlcgen.CreateRunParams{
			TenantID:    params.TenantID,
			RunID:       params.RunID,
			Status:      string(status),
			NextRunSeq:  nextRunSeq,
			CreatedAtUs: createdAtUs,
			UpdatedAtUs: updatedAtUs,
		})
		if err != nil {
			return mapSQLiteError(err)
		}
		row = created
		return nil
	})
	if err != nil {
		return ports.Run{}, err
	}
	return toPortRun(row), nil
}

func (s *ControlPlaneStore) GetRun(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID) (ports.Run, error) {
	if s == nil || s.db == nil {
		return ports.Run{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(tenantID); err != nil {
		return ports.Run{}, err
	}
	if err := validateBinaryUUID("run_id", runID); err != nil {
		return ports.Run{}, err
	}

	row, err := sqlcgen.New(s.db.Reader()).GetRun(ctx, sqlcgen.GetRunParams{
		TenantID: tenantID,
		RunID:    runID,
	})
	if err != nil {
		return ports.Run{}, mapSQLiteError(err)
	}
	return toPortRun(row), nil
}

func (s *ControlPlaneStore) ListRuns(ctx context.Context, filter ports.ListRunsFilter) (ports.ListRunsPage, error) {
	if s == nil || s.db == nil {
		return ports.ListRunsPage{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(filter.TenantID); err != nil {
		return ports.ListRunsPage{}, err
	}
	if filter.Status != nil && !filter.Status.Valid() {
		return ports.ListRunsPage{}, fmt.Errorf("%w: invalid filter status %q", ports.ErrInvalidInput, *filter.Status)
	}
	if filter.Cursor != nil {
		if filter.Cursor.CreatedAtUs < 0 {
			return ports.ListRunsPage{}, fmt.Errorf("%w: cursor created_at_us must be >= 0", ports.ErrInvalidInput)
		}
		if err := validateBinaryUUID("cursor.run_id", filter.Cursor.RunID); err != nil {
			return ports.ListRunsPage{}, err
		}
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = ports.DefaultListRunsLimit
	}
	if limit > ports.MaxListRunsLimit {
		limit = ports.MaxListRunsLimit
	}
	rowLimit := int64(limit) + 1

	q := sqlcgen.New(s.db.Reader())
	var rows []sqlcgen.Run
	var err error

	switch {
	case filter.Cursor == nil && filter.Status == nil:
		rows, err = q.ListRunsFirstPage(ctx, sqlcgen.ListRunsFirstPageParams{
			TenantID: filter.TenantID,
			RowLimit: rowLimit,
		})
	case filter.Cursor == nil && filter.Status != nil:
		rows, err = q.ListRunsFirstPageByStatus(ctx, sqlcgen.ListRunsFirstPageByStatusParams{
			TenantID: filter.TenantID,
			Status:   string(*filter.Status),
			RowLimit: rowLimit,
		})
	case filter.Cursor != nil && filter.Status == nil:
		rows, err = q.ListRunsAfterCursor(ctx, sqlcgen.ListRunsAfterCursorParams{
			TenantID:          filter.TenantID,
			CursorCreatedAtUs: filter.Cursor.CreatedAtUs,
			CursorRunID:       filter.Cursor.RunID,
			RowLimit:          rowLimit,
		})
	default:
		rows, err = q.ListRunsAfterCursorByStatus(ctx, sqlcgen.ListRunsAfterCursorByStatusParams{
			TenantID:          filter.TenantID,
			Status:            string(*filter.Status),
			CursorCreatedAtUs: filter.Cursor.CreatedAtUs,
			CursorRunID:       filter.Cursor.RunID,
			RowLimit:          rowLimit,
		})
	}
	if err != nil {
		return ports.ListRunsPage{}, mapSQLiteError(err)
	}

	var nextCursor *ports.RunCursor
	if len(rows) > limit {
		rows = rows[:limit]
		last := rows[len(rows)-1]
		nextCursor = &ports.RunCursor{
			CreatedAtUs: last.CreatedAtUs,
			RunID:       last.RunID,
		}
	}

	runs := make([]ports.Run, len(rows))
	for i, row := range rows {
		runs[i] = toPortRun(row)
	}
	return ports.ListRunsPage{
		Runs:       runs,
		NextCursor: nextCursor,
	}, nil
}

func (s *ControlPlaneStore) UpdateRunStatus(ctx context.Context, params ports.UpdateRunStatusParams) (ports.Run, error) {
	if s == nil || s.db == nil {
		return ports.Run{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(params.TenantID); err != nil {
		return ports.Run{}, err
	}
	if err := validateBinaryUUID("run_id", params.RunID); err != nil {
		return ports.Run{}, err
	}
	if !params.Status.Valid() {
		return ports.Run{}, fmt.Errorf("%w: invalid run status %q", ports.ErrInvalidInput, params.Status)
	}
	if params.ExpectedStatus != nil && !params.ExpectedStatus.Valid() {
		return ports.Run{}, fmt.Errorf("%w: invalid expected run status %q", ports.ErrInvalidInput, *params.ExpectedStatus)
	}
	if params.UpdatedAtUs < 0 {
		return ports.Run{}, fmt.Errorf("%w: updated_at_us must be >= 0", ports.ErrInvalidInput)
	}
	updatedAtUs := params.UpdatedAtUs
	if updatedAtUs == 0 {
		updatedAtUs = time.Now().UTC().UnixMicro()
	}

	var row sqlcgen.Run
	err := s.db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		q := sqlcgen.New(tx)
		if params.ExpectedStatus == nil {
			updated, err := q.UpdateRunStatus(ctx, sqlcgen.UpdateRunStatusParams{
				Status:      string(params.Status),
				UpdatedAtUs: updatedAtUs,
				TenantID:    params.TenantID,
				RunID:       params.RunID,
			})
			if err != nil {
				return mapSQLiteError(err)
			}
			row = updated
			return nil
		}

		updated, err := q.UpdateRunStatusIfExpected(ctx, sqlcgen.UpdateRunStatusIfExpectedParams{
			Status:         string(params.Status),
			UpdatedAtUs:    updatedAtUs,
			TenantID:       params.TenantID,
			RunID:          params.RunID,
			ExpectedStatus: string(*params.ExpectedStatus),
		})
		if err == nil {
			row = updated
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return mapSQLiteError(err)
		}

		if _, getErr := q.GetRun(ctx, sqlcgen.GetRunParams{
			TenantID: params.TenantID,
			RunID:    params.RunID,
		}); getErr != nil {
			return mapSQLiteError(getErr)
		}
		return fmt.Errorf("%w: run status does not match expected %q", ports.ErrConflict, *params.ExpectedStatus)
	})
	if err != nil {
		return ports.Run{}, err
	}
	return toPortRun(row), nil
}

func (s *ControlPlaneStore) UpsertNode(ctx context.Context, params ports.UpsertNodeParams) (ports.Node, error) {
	if s == nil || s.db == nil {
		return ports.Node{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(params.TenantID); err != nil {
		return ports.Node{}, err
	}
	if err := validateBinaryUUID("run_id", params.RunID); err != nil {
		return ports.Node{}, err
	}
	if err := validateBinaryUUID("node_id", params.NodeID); err != nil {
		return ports.Node{}, err
	}
	if !params.State.Valid() {
		return ports.Node{}, fmt.Errorf("%w: invalid node state %q", ports.ErrInvalidInput, params.State)
	}
	if params.LastAppliedRunSeq < 0 {
		return ports.Node{}, fmt.Errorf("%w: last_applied_run_seq must be >= 0", ports.ErrInvalidInput)
	}
	if params.InfraRetries < 0 {
		return ports.Node{}, fmt.Errorf("%w: infra_retries must be >= 0", ports.ErrInvalidInput)
	}
	if params.CreatedAtUs < 0 {
		return ports.Node{}, fmt.Errorf("%w: created_at_us must be >= 0", ports.ErrInvalidInput)
	}
	createdAtUs := params.CreatedAtUs
	if createdAtUs == 0 {
		createdAtUs = time.Now().UTC().UnixMicro()
	}

	if params.UpdatedAtUs < 0 {
		return ports.Node{}, fmt.Errorf("%w: updated_at_us must be >= 0", ports.ErrInvalidInput)
	}
	updatedAtUs := params.UpdatedAtUs
	if updatedAtUs == 0 {
		updatedAtUs = createdAtUs
	}

	var row sqlcgen.Node
	err := s.db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		upserted, err := sqlcgen.New(tx).UpsertNode(ctx, sqlcgen.UpsertNodeParams{
			TenantID:          params.TenantID,
			RunID:             params.RunID,
			NodeID:            params.NodeID,
			State:             string(params.State),
			LastAppliedRunSeq: params.LastAppliedRunSeq,
			InfraRetries:      params.InfraRetries,
			CreatedAtUs:       createdAtUs,
			UpdatedAtUs:       updatedAtUs,
		})
		if err != nil {
			return mapSQLiteError(err)
		}
		row = upserted
		return nil
	})
	if err != nil {
		return ports.Node{}, err
	}
	return toPortNode(row), nil
}

func (s *ControlPlaneStore) ListNodesByRun(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID) ([]ports.Node, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(tenantID); err != nil {
		return nil, err
	}
	if err := validateBinaryUUID("run_id", runID); err != nil {
		return nil, err
	}

	rows, err := sqlcgen.New(s.db.Reader()).ListNodesByRun(ctx, sqlcgen.ListNodesByRunParams{
		TenantID: tenantID,
		RunID:    runID,
	})
	if err != nil {
		return nil, mapSQLiteError(err)
	}

	nodes := make([]ports.Node, len(rows))
	for i, row := range rows {
		nodes[i] = toPortNode(row)
	}
	return nodes, nil
}

func validateTenantID(id identity.TenantID) error {
	if err := id.BinaryUUID().Validate(); err != nil {
		return fmt.Errorf("%w: invalid tenant_id: %w", ports.ErrInvalidInput, err)
	}
	return nil
}

func validateBinaryUUID(field string, id identity.BinaryUUID) error {
	if err := id.Validate(); err != nil {
		return fmt.Errorf("%w: invalid %s: %w", ports.ErrInvalidInput, field, err)
	}
	return nil
}

func mapSQLiteError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return ports.ErrNotFound
	}
	var sqliteErr *modernsqlite.Error
	if errors.As(err, &sqliteErr) {
		switch sqliteErr.Code() {
		case sqliteConstraintPrimaryKey, sqliteConstraintUnique:
			return fmt.Errorf("%w: %w", ports.ErrConflict, err)
		case sqliteConstraintForeignKey:
			return fmt.Errorf("%w: %w", ports.ErrNotFound, err)
		case sqliteConstraintCheck:
			return fmt.Errorf("%w: %w", ports.ErrInvalidInput, err)
		}
	}
	return err
}

func toPortRun(row sqlcgen.Run) ports.Run {
	return ports.Run{
		TenantID:    row.TenantID,
		RunID:       row.RunID,
		Status:      ports.RunStatus(row.Status),
		NextRunSeq:  row.NextRunSeq,
		CreatedAtUs: row.CreatedAtUs,
		UpdatedAtUs: row.UpdatedAtUs,
	}
}

func toPortNode(row sqlcgen.Node) ports.Node {
	return ports.Node{
		TenantID:          row.TenantID,
		RunID:             row.RunID,
		NodeID:            row.NodeID,
		State:             ports.NodeState(row.State),
		LastAppliedRunSeq: row.LastAppliedRunSeq,
		InfraRetries:      row.InfraRetries,
		CreatedAtUs:       row.CreatedAtUs,
		UpdatedAtUs:       row.UpdatedAtUs,
	}
}
