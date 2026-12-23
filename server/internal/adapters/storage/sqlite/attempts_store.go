package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/sqlcgen"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

var _ ports.AttemptStore = (*ControlPlaneStore)(nil)

func (s *ControlPlaneStore) CreateAttempt(ctx context.Context, params ports.CreateAttemptParams) (ports.ExecutionAttempt, error) {
	if s == nil || s.db == nil {
		return ports.ExecutionAttempt{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(params.TenantID); err != nil {
		return ports.ExecutionAttempt{}, err
	}
	if err := validateBinaryUUID("run_id", params.RunID); err != nil {
		return ports.ExecutionAttempt{}, err
	}
	if err := validateBinaryUUID("node_id", params.NodeID); err != nil {
		return ports.ExecutionAttempt{}, err
	}
	if err := validateBinaryUUID("attempt_id", params.AttemptID); err != nil {
		return ports.ExecutionAttempt{}, err
	}
	if params.StartedAtUs < 0 {
		return ports.ExecutionAttempt{}, fmt.Errorf("%w: started_at_us must be >= 0", ports.ErrInvalidInput)
	}
	startedAtUs := params.StartedAtUs
	if startedAtUs == 0 {
		startedAtUs = time.Now().UTC().UnixMicro()
	}

	var out ports.ExecutionAttempt
	err := s.InWriteTx(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		row, err := sqlcgen.New(tx).CreateAttempt(txCtx, sqlcgen.CreateAttemptParams{
			TenantID:     params.TenantID,
			RunID:        params.RunID,
			NodeID:       params.NodeID,
			AttemptID:    params.AttemptID,
			State:        string(ports.AttemptStateRunning),
			WorktreePath: params.WorktreePath,
			ExitCode:     sql.NullInt64{},
			StartedAtUs:  startedAtUs,
			EndedAtUs:    0,
		})
		if err != nil {
			return mapSQLiteError(err)
		}
		out = toPortAttempt(row)
		return nil
	})
	if err != nil {
		return ports.ExecutionAttempt{}, err
	}
	return out, nil
}

func (s *ControlPlaneStore) FinishAttempt(ctx context.Context, params ports.FinishAttemptParams) (ports.ExecutionAttempt, error) {
	if s == nil || s.db == nil {
		return ports.ExecutionAttempt{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(params.TenantID); err != nil {
		return ports.ExecutionAttempt{}, err
	}
	if err := validateBinaryUUID("run_id", params.RunID); err != nil {
		return ports.ExecutionAttempt{}, err
	}
	if err := validateBinaryUUID("node_id", params.NodeID); err != nil {
		return ports.ExecutionAttempt{}, err
	}
	if err := validateBinaryUUID("attempt_id", params.AttemptID); err != nil {
		return ports.ExecutionAttempt{}, err
	}
	if !params.State.Valid() || params.State == ports.AttemptStateRunning {
		return ports.ExecutionAttempt{}, fmt.Errorf("%w: invalid terminal attempt state %q", ports.ErrInvalidInput, params.State)
	}
	if params.EndedAtUs < 0 {
		return ports.ExecutionAttempt{}, fmt.Errorf("%w: ended_at_us must be >= 0", ports.ErrInvalidInput)
	}
	endedAtUs := params.EndedAtUs
	if endedAtUs == 0 {
		endedAtUs = time.Now().UTC().UnixMicro()
	}

	var exitCode sql.NullInt64
	if params.ExitCode != nil {
		exitCode = sql.NullInt64{Int64: int64(*params.ExitCode), Valid: true}
	}

	var out ports.ExecutionAttempt
	err := s.InWriteTx(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		q := sqlcgen.New(tx)
		row, err := q.FinishAttempt(txCtx, sqlcgen.FinishAttemptParams{
			State:     string(params.State),
			ExitCode:  exitCode,
			EndedAtUs: endedAtUs,
			TenantID:  params.TenantID,
			RunID:     params.RunID,
			NodeID:    params.NodeID,
			AttemptID: params.AttemptID,
		})
		if err == nil {
			out = toPortAttempt(row)
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return mapSQLiteError(err)
		}
		if _, getErr := q.GetAttempt(txCtx, sqlcgen.GetAttemptParams{
			TenantID:  params.TenantID,
			RunID:     params.RunID,
			NodeID:    params.NodeID,
			AttemptID: params.AttemptID,
		}); getErr != nil {
			return mapSQLiteError(getErr)
		}
		return fmt.Errorf("%w: attempt is not in RUNNING state", ports.ErrConflict)
	})
	if err != nil {
		return ports.ExecutionAttempt{}, err
	}
	return out, nil
}

func (s *ControlPlaneStore) GetAttempt(
	ctx context.Context,
	tenantID identity.TenantID,
	runID, nodeID, attemptID identity.BinaryUUID,
) (ports.ExecutionAttempt, error) {
	if s == nil || s.db == nil {
		return ports.ExecutionAttempt{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(tenantID); err != nil {
		return ports.ExecutionAttempt{}, err
	}
	if err := validateBinaryUUID("run_id", runID); err != nil {
		return ports.ExecutionAttempt{}, err
	}
	if err := validateBinaryUUID("node_id", nodeID); err != nil {
		return ports.ExecutionAttempt{}, err
	}
	if err := validateBinaryUUID("attempt_id", attemptID); err != nil {
		return ports.ExecutionAttempt{}, err
	}

	var dbtx sqlcgen.DBTX = s.db.Reader()
	if tx, ok := txFromContext(ctx); ok {
		dbtx = tx
	}
	row, err := sqlcgen.New(dbtx).GetAttempt(ctx, sqlcgen.GetAttemptParams{
		TenantID:  tenantID,
		RunID:     runID,
		NodeID:    nodeID,
		AttemptID: attemptID,
	})
	if err != nil {
		return ports.ExecutionAttempt{}, mapSQLiteError(err)
	}
	return toPortAttempt(row), nil
}

func (s *ControlPlaneStore) ListAttemptsByRun(
	ctx context.Context,
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
) ([]ports.ExecutionAttempt, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(tenantID); err != nil {
		return nil, err
	}
	if err := validateBinaryUUID("run_id", runID); err != nil {
		return nil, err
	}

	var dbtx sqlcgen.DBTX = s.db.Reader()
	if tx, ok := txFromContext(ctx); ok {
		dbtx = tx
	}
	rows, err := sqlcgen.New(dbtx).ListAttemptsByRun(ctx, sqlcgen.ListAttemptsByRunParams{
		TenantID: tenantID,
		RunID:    runID,
	})
	if err != nil {
		return nil, mapSQLiteError(err)
	}
	return toPortAttempts(rows), nil
}

func (s *ControlPlaneStore) ListOrphanedRunningAttempts(ctx context.Context) ([]ports.ExecutionAttempt, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("sqlite control plane store db must not be nil")
	}
	var dbtx sqlcgen.DBTX = s.db.Reader()
	if tx, ok := txFromContext(ctx); ok {
		dbtx = tx
	}
	rows, err := sqlcgen.New(dbtx).ListOrphanedRunningAttempts(ctx)
	if err != nil {
		return nil, mapSQLiteError(err)
	}
	return toPortAttempts(rows), nil
}

func (s *ControlPlaneStore) ListRunningAttemptsByRun(
	ctx context.Context,
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
) ([]ports.ExecutionAttempt, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(tenantID); err != nil {
		return nil, err
	}
	if err := validateBinaryUUID("run_id", runID); err != nil {
		return nil, err
	}

	var dbtx sqlcgen.DBTX = s.db.Reader()
	if tx, ok := txFromContext(ctx); ok {
		dbtx = tx
	}
	rows, err := sqlcgen.New(dbtx).ListRunningAttemptsByRun(ctx, sqlcgen.ListRunningAttemptsByRunParams{
		TenantID: tenantID,
		RunID:    runID,
	})
	if err != nil {
		return nil, mapSQLiteError(err)
	}
	return toPortAttempts(rows), nil
}

func toPortAttempts(rows []sqlcgen.Attempt) []ports.ExecutionAttempt {
	out := make([]ports.ExecutionAttempt, len(rows))
	for i, r := range rows {
		out[i] = toPortAttempt(r)
	}
	return out
}

func toPortAttempt(row sqlcgen.Attempt) ports.ExecutionAttempt {
	var exitCode *int32
	if row.ExitCode.Valid && row.ExitCode.Int64 >= math.MinInt32 && row.ExitCode.Int64 <= math.MaxInt32 {
		v := int32(row.ExitCode.Int64)
		exitCode = &v
	}
	return ports.ExecutionAttempt{
		TenantID:     row.TenantID,
		RunID:        row.RunID,
		NodeID:       row.NodeID,
		AttemptID:    row.AttemptID,
		State:        ports.AttemptState(row.State),
		WorktreePath: row.WorktreePath,
		ExitCode:     exitCode,
		StartedAtUs:  row.StartedAtUs,
		EndedAtUs:    row.EndedAtUs,
	}
}
