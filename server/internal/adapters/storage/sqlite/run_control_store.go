package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/sqlcgen"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

const runStateChangedEventType = "run.state_changed"

var (
	_ ports.RunControlStore   = (*ControlPlaneStore)(nil)
	_ ports.ExecutionRunStore = (*ControlPlaneStore)(nil)
)

// NotifyOutbox triggers the outbox dispatcher wakeup callback; callers inside a write TX must invoke only post-commit.
func (s *ControlPlaneStore) NotifyOutbox() {
	if s == nil {
		return
	}
	s.wakeupMu.RLock()
	wakeup := s.wakeupFn
	s.wakeupMu.RUnlock()
	if wakeup != nil {
		wakeup()
	}
}

func (s *ControlPlaneStore) CreateRunSummary(ctx context.Context, params ports.CreateRunSummaryParams) (ports.RunSummary, error) {
	if s == nil || s.db == nil {
		return ports.RunSummary{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(params.TenantID); err != nil {
		return ports.RunSummary{}, err
	}
	if err := validateBinaryUUID("run_id", params.RunID); err != nil {
		return ports.RunSummary{}, err
	}
	if !params.EventID.IsZero() {
		if err := validateBinaryUUID("event_id", params.EventID); err != nil {
			return ports.RunSummary{}, err
		}
	}
	if strings.TrimSpace(params.ScopeID) == "" {
		return ports.RunSummary{}, fmt.Errorf("%w: scope_id must not be empty", ports.ErrInvalidInput)
	}
	if strings.TrimSpace(params.Objective) == "" {
		return ports.RunSummary{}, fmt.Errorf("%w: objective must not be empty", ports.ErrInvalidInput)
	}

	effectiveTier := params.EffectiveTier
	if effectiveTier == ports.ExecutionTierUnspecified {
		effectiveTier = ports.ExecutionTierStandard
	} else if !isValidExecutionTier(effectiveTier) {
		return ports.RunSummary{}, fmt.Errorf("%w: invalid effective_tier %d", ports.ErrInvalidInput, effectiveTier)
	}

	if params.OccurredAtUs < 0 {
		return ports.RunSummary{}, fmt.Errorf("%w: occurred_at_us must be >= 0", ports.ErrInvalidInput)
	}
	ts := params.OccurredAtUs
	if ts == 0 {
		ts = time.Now().UTC().UnixMicro()
	}

	replayRetention := params.ReplayRetention
	if replayRetention == 0 {
		replayRetention = ports.MinReplayRetention
	} else if replayRetention < ports.MinReplayRetention {
		return ports.RunSummary{}, fmt.Errorf("%w: replay_retention must be >= %v", ports.ErrInvalidInput, ports.MinReplayRetention)
	}
	if params.MaxOutboxPending < 0 {
		return ports.RunSummary{}, fmt.Errorf("%w: max_outbox_pending must be >= 0", ports.ErrInvalidInput)
	}

	eventID := params.EventID
	if eventID.IsZero() {
		var err error
		eventID, err = identity.NewUUIDv7At(time.UnixMicro(ts).UTC())
		if err != nil {
			return ports.RunSummary{}, fmt.Errorf("%w: generate event_id: %w", ports.ErrInvalidInput, err)
		}
	}

	serverEventCopy := nonNilCopy(params.ServerEventBytes)
	_, inOuterTx := txFromContext(ctx)

	var out ports.RunSummary
	err := s.InWriteTx(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		q := sqlcgen.New(tx)

		maxPending := params.MaxOutboxPending
		if maxPending == 0 {
			maxPending = s.defaultMaxOutboxPending
		}
		if maxPending > 0 {
			health, err := q.GetOutboxHealth(txCtx)
			if err != nil {
				return mapSQLiteError(err)
			}
			if health.PendingCount >= maxPending {
				return ports.ErrOutboxBackpressure
			}
		}

		created, err := q.CreateRunSummary(txCtx, sqlcgen.CreateRunSummaryParams{
			TenantID:      params.TenantID,
			RunID:         params.RunID,
			ScopeID:       params.ScopeID,
			Objective:     params.Objective,
			EffectiveTier: int64(effectiveTier),
			AdapterID:     params.AdapterID,
			RepoPath:      params.RepoPath,
			BaseRef:       params.BaseRef,
			CreatedAtUs:   ts,
			UpdatedAtUs:   ts,
		})
		if err != nil {
			return mapSQLiteError(err)
		}

		if err := q.InsertOutboxEvent(txCtx, sqlcgen.InsertOutboxEventParams{
			EventID:         eventID,
			TenantID:        params.TenantID,
			RunID:           params.RunID,
			RunSeq:          1,
			EventType:       runStateChangedEventType,
			PayloadBytes:    serverEventCopy,
			Status:          string(ports.OutboxStatusPending),
			Attempts:        0,
			NextAttemptAtUs: ts,
			LastError:       "",
			OccurredAtUs:    ts,
			CreatedAtUs:     ts,
			DispatchedAtUs:  0,
		}); err != nil {
			return mapSQLiteError(err)
		}

		retainUntilUs := ts + replayRetention.Microseconds()
		if err := q.InsertReplayEvent(txCtx, sqlcgen.InsertReplayEventParams{
			TenantID:         params.TenantID,
			RunID:            params.RunID,
			RunSeq:           1,
			EventID:          eventID,
			EventType:        runStateChangedEventType,
			ServerEventBytes: serverEventCopy,
			RecordedAtUs:     ts,
			RetainUntilUs:    retainUntilUs,
		}); err != nil {
			return mapSQLiteError(err)
		}

		if s.afterEmitHook != nil {
			if err := s.afterEmitHook(txCtx, tx); err != nil {
				return err
			}
		}

		summary, err := toPortRunSummaryFull(
			created.TenantID,
			created.RunID,
			created.ScopeID,
			created.Objective,
			created.Status,
			created.RunState,
			created.EffectiveTier,
			created.NextRunSeq,
			created.MinRetainedRunSeq,
			created.AdapterID,
			created.RepoPath,
			created.BaseRef,
			created.BaseSha,
			created.CreatedAtUs,
			created.UpdatedAtUs,
		)
		if err != nil {
			return err
		}
		out = summary
		return nil
	})
	if err != nil {
		return ports.RunSummary{}, err
	}

	if !inOuterTx {
		s.NotifyOutbox()
	}
	return out, nil
}

func (s *ControlPlaneStore) GetRunSummary(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID) (ports.RunSummary, error) {
	if s == nil || s.db == nil {
		return ports.RunSummary{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(tenantID); err != nil {
		return ports.RunSummary{}, err
	}
	if err := validateBinaryUUID("run_id", runID); err != nil {
		return ports.RunSummary{}, err
	}

	var dbtx sqlcgen.DBTX = s.db.Reader()
	if tx, ok := txFromContext(ctx); ok {
		dbtx = tx
	}
	row, err := sqlcgen.New(dbtx).GetRunSummary(ctx, sqlcgen.GetRunSummaryParams{
		TenantID: tenantID,
		RunID:    runID,
	})
	if err != nil {
		return ports.RunSummary{}, mapSQLiteError(err)
	}
	return toPortRunSummaryFull(
		row.TenantID,
		row.RunID,
		row.ScopeID,
		row.Objective,
		row.Status,
		row.RunState,
		row.EffectiveTier,
		row.NextRunSeq,
		row.MinRetainedRunSeq,
		row.AdapterID,
		row.RepoPath,
		row.BaseRef,
		row.BaseSha,
		row.CreatedAtUs,
		row.UpdatedAtUs,
	)
}

func (s *ControlPlaneStore) ListRunsSummary(ctx context.Context, filter ports.ListRunsSummaryFilter) (ports.ListRunsSummaryPage, error) {
	if s == nil || s.db == nil {
		return ports.ListRunsSummaryPage{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(filter.TenantID); err != nil {
		return ports.ListRunsSummaryPage{}, err
	}

	var filterTier int64
	var tierValue int64
	if filter.Tier != nil {
		if !isValidExecutionTier(*filter.Tier) {
			return ports.ListRunsSummaryPage{}, fmt.Errorf("%w: invalid tier_filter %d", ports.ErrInvalidInput, *filter.Tier)
		}
		filterTier = 1
		tierValue = int64(*filter.Tier)
	}

	var filterScope int64
	if filter.ScopeID != "" {
		filterScope = 1
	}

	var filterStates int64
	statesJSON := "[]"
	if len(filter.States) > 0 {
		filterStates = 1
		rawStates := make([]string, len(filter.States))
		for i, st := range filter.States {
			if !isValidRunState(st) {
				return ports.ListRunsSummaryPage{}, fmt.Errorf("%w: invalid run_state filter %q", ports.ErrInvalidInput, st)
			}
			rawStates[i] = string(st)
		}
		encoded, err := json.Marshal(rawStates)
		if err != nil {
			return ports.ListRunsSummaryPage{}, fmt.Errorf("marshal states filter: %w", err)
		}
		statesJSON = string(encoded)
	}

	if filter.Cursor != nil {
		if filter.Cursor.CreatedAtUs < 0 {
			return ports.ListRunsSummaryPage{}, fmt.Errorf("%w: cursor created_at_us must be >= 0", ports.ErrInvalidInput)
		}
		if err := validateBinaryUUID("cursor.run_id", filter.Cursor.RunID); err != nil {
			return ports.ListRunsSummaryPage{}, err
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
	var summaries []ports.RunSummary
	if filter.Cursor == nil {
		rows, err := q.ListRunsSummaryFirstPage(ctx, sqlcgen.ListRunsSummaryFirstPageParams{
			TenantID:     filter.TenantID,
			FilterTier:   filterTier,
			TierValue:    tierValue,
			FilterScope:  filterScope,
			ScopeID:      filter.ScopeID,
			FilterStates: filterStates,
			StatesJson:   statesJSON,
			RowLimit:     rowLimit,
		})
		if err != nil {
			return ports.ListRunsSummaryPage{}, mapSQLiteError(err)
		}
		summaries = make([]ports.RunSummary, len(rows))
		for i, r := range rows {
			s, err := toPortRunSummaryFull(r.TenantID, r.RunID, r.ScopeID, r.Objective, r.Status, r.RunState, r.EffectiveTier, r.NextRunSeq, r.MinRetainedRunSeq, r.AdapterID, r.RepoPath, r.BaseRef, r.BaseSha, r.CreatedAtUs, r.UpdatedAtUs)
			if err != nil {
				return ports.ListRunsSummaryPage{}, err
			}
			summaries[i] = s
		}
	} else {
		rows, err := q.ListRunsSummaryAfterCursor(ctx, sqlcgen.ListRunsSummaryAfterCursorParams{
			TenantID:          filter.TenantID,
			FilterTier:        filterTier,
			TierValue:         tierValue,
			FilterScope:       filterScope,
			ScopeID:           filter.ScopeID,
			FilterStates:      filterStates,
			StatesJson:        statesJSON,
			CursorCreatedAtUs: filter.Cursor.CreatedAtUs,
			CursorRunID:       filter.Cursor.RunID,
			RowLimit:          rowLimit,
		})
		if err != nil {
			return ports.ListRunsSummaryPage{}, mapSQLiteError(err)
		}
		summaries = make([]ports.RunSummary, len(rows))
		for i, r := range rows {
			s, err := toPortRunSummaryFull(r.TenantID, r.RunID, r.ScopeID, r.Objective, r.Status, r.RunState, r.EffectiveTier, r.NextRunSeq, r.MinRetainedRunSeq, r.AdapterID, r.RepoPath, r.BaseRef, r.BaseSha, r.CreatedAtUs, r.UpdatedAtUs)
			if err != nil {
				return ports.ListRunsSummaryPage{}, err
			}
			summaries[i] = s
		}
	}

	var nextCursor *ports.RunCursor
	if len(summaries) > limit {
		summaries = summaries[:limit]
		last := summaries[len(summaries)-1]
		nextCursor = &ports.RunCursor{
			CreatedAtUs: last.CreatedAtUs,
			RunID:       last.RunID,
		}
	}

	return ports.ListRunsSummaryPage{
		Runs:       summaries,
		NextCursor: nextCursor,
	}, nil
}

func (s *ControlPlaneStore) CancelRun(ctx context.Context, params ports.CancelRunParams) (ports.CancelRunResult, error) {
	if s == nil || s.db == nil {
		return ports.CancelRunResult{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(params.TenantID); err != nil {
		return ports.CancelRunResult{}, err
	}
	if err := validateBinaryUUID("run_id", params.RunID); err != nil {
		return ports.CancelRunResult{}, err
	}
	if params.OccurredAtUs < 0 {
		return ports.CancelRunResult{}, fmt.Errorf("%w: occurred_at_us must be >= 0", ports.ErrInvalidInput)
	}
	ts := params.OccurredAtUs
	if ts == 0 {
		ts = time.Now().UTC().UnixMicro()
	}

	replayRetention := params.ReplayRetention
	if replayRetention == 0 {
		replayRetention = ports.MinReplayRetention
	} else if replayRetention < ports.MinReplayRetention {
		return ports.CancelRunResult{}, fmt.Errorf("%w: replay_retention must be >= %v", ports.ErrInvalidInput, ports.MinReplayRetention)
	}

	_, inOuterTx := txFromContext(ctx)
	var out ports.CancelRunResult

	err := s.InWriteTx(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		q := sqlcgen.New(tx)
		row, err := q.GetRunSummary(txCtx, sqlcgen.GetRunSummaryParams{
			TenantID: params.TenantID,
			RunID:    params.RunID,
		})
		if err != nil {
			return mapSQLiteError(err)
		}

		prevState, err := resolveRunState(row.Status, row.RunState)
		if err != nil {
			return err
		}

		switch prevState {
		case ports.RunStateCompleted, ports.RunStateFailedTerminal:
			return ports.ErrRunTerminalNotCancel
		case ports.RunStateCancelled:
			out = ports.CancelRunResult{
				State:           ports.RunStateCancelled,
				SettledAtRunSeq: row.NextRunSeq - 1,
				EventEmitted:    false,
			}
			return nil
		}

		if params.BuildEvent == nil {
			return fmt.Errorf("%w: build_event callback must not be nil", ports.ErrInvalidInput)
		}

		allocatedSeq := row.NextRunSeq
		eventID, serverEventBytes, err := params.BuildEvent(allocatedSeq, prevState)
		if err != nil {
			return err
		}
		if eventID.IsZero() {
			var idErr error
			eventID, idErr = identity.NewUUIDv7At(time.UnixMicro(ts).UTC())
			if idErr != nil {
				return fmt.Errorf("%w: generate event_id: %w", ports.ErrInvalidInput, idErr)
			}
		} else if err := validateBinaryUUID("event_id", eventID); err != nil {
			return err
		}

		if _, err := q.CancelRunTransition(txCtx, sqlcgen.CancelRunTransitionParams{
			UpdatedAtUs: ts,
			TenantID:    params.TenantID,
			RunID:       params.RunID,
		}); err != nil {
			return mapSQLiteError(err)
		}

		serverEventCopy := nonNilCopy(serverEventBytes)
		// Critical state transition: bypasses normal pending outbox backpressure.
		if err := q.InsertOutboxEvent(txCtx, sqlcgen.InsertOutboxEventParams{
			EventID:         eventID,
			TenantID:        params.TenantID,
			RunID:           params.RunID,
			RunSeq:          allocatedSeq,
			EventType:       runStateChangedEventType,
			PayloadBytes:    serverEventCopy,
			Status:          string(ports.OutboxStatusPending),
			Attempts:        0,
			NextAttemptAtUs: ts,
			LastError:       "",
			OccurredAtUs:    ts,
			CreatedAtUs:     ts,
			DispatchedAtUs:  0,
		}); err != nil {
			return mapSQLiteError(err)
		}

		retainUntilUs := ts + replayRetention.Microseconds()
		if err := q.InsertReplayEvent(txCtx, sqlcgen.InsertReplayEventParams{
			TenantID:         params.TenantID,
			RunID:            params.RunID,
			RunSeq:           allocatedSeq,
			EventID:          eventID,
			EventType:        runStateChangedEventType,
			ServerEventBytes: serverEventCopy,
			RecordedAtUs:     ts,
			RetainUntilUs:    retainUntilUs,
		}); err != nil {
			return mapSQLiteError(err)
		}

		if s.afterEmitHook != nil {
			if err := s.afterEmitHook(txCtx, tx); err != nil {
				return err
			}
		}

		out = ports.CancelRunResult{
			State:           ports.RunStateCancelled,
			SettledAtRunSeq: allocatedSeq,
			EventEmitted:    true,
		}
		return nil
	})
	if err != nil {
		return ports.CancelRunResult{}, err
	}

	if !inOuterTx && out.EventEmitted {
		s.NotifyOutbox()
	}
	return out, nil
}

func (s *ControlPlaneStore) GetRunReplayBounds(ctx context.Context, tenantID identity.TenantID, runID identity.BinaryUUID) (ports.RunReplayBounds, error) {
	if s == nil || s.db == nil {
		return ports.RunReplayBounds{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(tenantID); err != nil {
		return ports.RunReplayBounds{}, err
	}
	if err := validateBinaryUUID("run_id", runID); err != nil {
		return ports.RunReplayBounds{}, err
	}

	var dbtx sqlcgen.DBTX = s.db.Reader()
	if tx, ok := txFromContext(ctx); ok {
		dbtx = tx
	}
	row, err := sqlcgen.New(dbtx).GetRunReplayBounds(ctx, sqlcgen.GetRunReplayBoundsParams{
		TenantID: tenantID,
		RunID:    runID,
	})
	if err != nil {
		return ports.RunReplayBounds{}, mapSQLiteError(err)
	}
	return ports.RunReplayBounds{
		NextRunSeq:        row.NextRunSeq,
		MinRetainedRunSeq: row.MinRetainedRunSeq,
	}, nil
}

func resolveRunState(status, runState string) (ports.RunState, error) {
	if runState != "" {
		st := ports.RunState(runState)
		if !isValidRunState(st) {
			return "", fmt.Errorf("%w: unrecognized run_state %q", ports.ErrInvalidInput, runState)
		}
		return st, nil
	}
	switch ports.RunStatus(status) {
	case ports.RunStatusPending:
		return ports.RunStateQueued, nil
	case ports.RunStatusRunning:
		return ports.RunStateRunning, nil
	case ports.RunStatusCompleted:
		return ports.RunStateCompleted, nil
	case ports.RunStatusFailed:
		return ports.RunStateFailedTerminal, nil
	case ports.RunStatusCancelled:
		return ports.RunStateCancelled, nil
	default:
		return "", fmt.Errorf("%w: unrecognized legacy run status %q", ports.ErrInvalidInput, status)
	}
}

func isValidRunState(st ports.RunState) bool {
	switch st {
	case ports.RunStateQueued,
		ports.RunStatePlanning,
		ports.RunStateAwaitingHuman,
		ports.RunStateRunning,
		ports.RunStateVerifying,
		ports.RunStateIntegrating,
		ports.RunStateFrozenEmergency,
		ports.RunStateFrozenNeedsRetry,
		ports.RunStateCompleted,
		ports.RunStateFailedTerminal,
		ports.RunStateCancelled:
		return true
	default:
		return false
	}
}

func isValidExecutionTier(t ports.ExecutionTier) bool {
	return t == ports.ExecutionTierStandard
}

func (s *ControlPlaneStore) SetRunBaseSHA(
	ctx context.Context,
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
	baseSHA string,
	updatedAtUs int64,
) error {
	if s == nil || s.db == nil {
		return errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(tenantID); err != nil {
		return err
	}
	if err := validateBinaryUUID("run_id", runID); err != nil {
		return err
	}
	if strings.TrimSpace(baseSHA) == "" {
		return fmt.Errorf("%w: base_sha must not be empty", ports.ErrInvalidInput)
	}
	if updatedAtUs < 0 {
		return fmt.Errorf("%w: updated_at_us must be >= 0", ports.ErrInvalidInput)
	}
	if updatedAtUs == 0 {
		updatedAtUs = time.Now().UTC().UnixMicro()
	}

	return s.InWriteTx(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		n, err := sqlcgen.New(tx).SetRunBaseSHA(txCtx, sqlcgen.SetRunBaseSHAParams{
			BaseSha:     baseSHA,
			UpdatedAtUs: updatedAtUs,
			TenantID:    tenantID,
			RunID:       runID,
		})
		if err != nil {
			return mapSQLiteError(err)
		}
		if n == 0 {
			return ports.ErrNotFound
		}
		return nil
	})
}

func (s *ControlPlaneStore) ListQueuedDispatchableRuns(ctx context.Context) ([]ports.RunSummary, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("sqlite control plane store db must not be nil")
	}
	var dbtx sqlcgen.DBTX = s.db.Reader()
	if tx, ok := txFromContext(ctx); ok {
		dbtx = tx
	}
	rows, err := sqlcgen.New(dbtx).ListQueuedDispatchableRuns(ctx)
	if err != nil {
		return nil, mapSQLiteError(err)
	}
	out := make([]ports.RunSummary, len(rows))
	for i, r := range rows {
		summary, err := toPortRunSummaryFull(r.TenantID, r.RunID, r.ScopeID, r.Objective, r.Status, r.RunState, r.EffectiveTier, r.NextRunSeq, r.MinRetainedRunSeq, r.AdapterID, r.RepoPath, r.BaseRef, r.BaseSha, r.CreatedAtUs, r.UpdatedAtUs)
		if err != nil {
			return nil, err
		}
		out[i] = summary
	}
	return out, nil
}

func (s *ControlPlaneStore) ListOrphanedRunningRuns(ctx context.Context) ([]ports.RunSummary, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("sqlite control plane store db must not be nil")
	}
	var dbtx sqlcgen.DBTX = s.db.Reader()
	if tx, ok := txFromContext(ctx); ok {
		dbtx = tx
	}
	rows, err := sqlcgen.New(dbtx).ListOrphanedRunningRuns(ctx)
	if err != nil {
		return nil, mapSQLiteError(err)
	}
	out := make([]ports.RunSummary, len(rows))
	for i, r := range rows {
		summary, err := toPortRunSummaryFull(r.TenantID, r.RunID, r.ScopeID, r.Objective, r.Status, r.RunState, r.EffectiveTier, r.NextRunSeq, r.MinRetainedRunSeq, r.AdapterID, r.RepoPath, r.BaseRef, r.BaseSha, r.CreatedAtUs, r.UpdatedAtUs)
		if err != nil {
			return nil, err
		}
		out[i] = summary
	}
	return out, nil
}

func toPortRunSummary(
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
	scopeID string,
	objective string,
	status string,
	runState string,
	effectiveTier int64,
	nextRunSeq int64,
	minRetainedRunSeq int64,
	createdAtUs int64,
	updatedAtUs int64,
) (ports.RunSummary, error) {
	return toPortRunSummaryFull(
		tenantID,
		runID,
		scopeID,
		objective,
		status,
		runState,
		effectiveTier,
		nextRunSeq,
		minRetainedRunSeq,
		"",
		"",
		"",
		"",
		createdAtUs,
		updatedAtUs,
	)
}

func toPortRunSummaryFull(
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
	scopeID string,
	objective string,
	status string,
	runState string,
	effectiveTier int64,
	nextRunSeq int64,
	minRetainedRunSeq int64,
	adapterID string,
	repoPath string,
	baseRef string,
	baseSHA string,
	createdAtUs int64,
	updatedAtUs int64,
) (ports.RunSummary, error) {
	resolvedState, err := resolveRunState(status, runState)
	if err != nil {
		return ports.RunSummary{}, err
	}
	if effectiveTier < 0 || effectiveTier > math.MaxInt32 {
		return ports.RunSummary{}, fmt.Errorf("%w: effective_tier out of range %d", ports.ErrInvalidInput, effectiveTier)
	}
	return ports.RunSummary{
		TenantID:          tenantID,
		RunID:             runID,
		ScopeID:           scopeID,
		Objective:         objective,
		State:             resolvedState,
		EffectiveTier:     ports.ExecutionTier(effectiveTier),
		NextRunSeq:        nextRunSeq,
		MinRetainedRunSeq: minRetainedRunSeq,
		AdapterID:         adapterID,
		RepoPath:          repoPath,
		BaseRef:           baseRef,
		BaseSHA:           baseSHA,
		CreatedAtUs:       createdAtUs,
		UpdatedAtUs:       updatedAtUs,
	}, nil
}
