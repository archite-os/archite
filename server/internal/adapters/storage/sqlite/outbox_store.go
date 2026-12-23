package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/sqlcgen"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

const (
	defaultDueOutboxLimit = 64
	maxDueOutboxLimit     = 500
)

type runKey struct {
	tenantID identity.TenantID
	runID    identity.BinaryUUID
}

func (s *ControlPlaneStore) AtomicEmit(ctx context.Context, params ports.AtomicEmitParams) (ports.EmitResult, error) {
	if s == nil || s.db == nil {
		return ports.EmitResult{}, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateAtomicEmitParams(params); err != nil {
		return ports.EmitResult{}, err
	}

	replayRetention := params.ReplayRetention
	if replayRetention == 0 {
		replayRetention = ports.MinReplayRetention
	}

	payloadCopy := nonNilCopy(params.Payload)
	serverEventSrc := params.ServerEventBytes
	if serverEventSrc == nil {
		serverEventSrc = payloadCopy
	}
	serverEventCopy := nonNilCopy(serverEventSrc)

	var result ports.EmitResult
	err := s.db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		q := sqlcgen.New(tx)

		maxPending := params.MaxOutboxPending
		if maxPending == 0 {
			maxPending = s.defaultMaxOutboxPending
		}
		if !params.Critical && maxPending > 0 {
			health, err := q.GetOutboxHealth(ctx)
			if err != nil {
				return mapSQLiteError(err)
			}
			if health.PendingCount >= maxPending {
				return ports.ErrOutboxBackpressure
			}
		}

		ts := params.OccurredAtUs
		if ts == 0 {
			ts = time.Now().UTC().UnixMicro()
		}

		eventID := params.EventID
		if eventID.IsZero() {
			var idErr error
			eventID, idErr = identity.NewUUIDv7At(time.UnixMicro(ts).UTC())
			if idErr != nil {
				return fmt.Errorf("%w: generate event_id: %w", ports.ErrInvalidInput, idErr)
			}
		}

		if params.Run != nil {
			if err := applyRunMutation(ctx, q, params.TenantID, params.RunID, params.Run, ts); err != nil {
				return err
			}
		}

		runRow, err := q.AllocNextRunSeq(ctx, sqlcgen.AllocNextRunSeqParams{
			UpdatedAtUs: ts,
			TenantID:    params.TenantID,
			RunID:       params.RunID,
		})
		if err != nil {
			return mapSQLiteError(err)
		}
		allocatedSeq := runRow.NextRunSeq - 1

		var emittedNode *ports.Node
		if params.Node != nil {
			nodeRow, err := q.UpsertNode(ctx, sqlcgen.UpsertNodeParams{
				TenantID:          params.TenantID,
				RunID:             params.RunID,
				NodeID:            params.Node.NodeID,
				State:             string(params.Node.State),
				LastAppliedRunSeq: allocatedSeq,
				InfraRetries:      params.Node.InfraRetries,
				CreatedAtUs:       ts,
				UpdatedAtUs:       ts,
			})
			if err != nil {
				return mapSQLiteError(err)
			}
			n := toPortNode(nodeRow)
			emittedNode = &n
		}

		if err := q.InsertOutboxEvent(ctx, sqlcgen.InsertOutboxEventParams{
			EventID:         eventID,
			TenantID:        params.TenantID,
			RunID:           params.RunID,
			RunSeq:          allocatedSeq,
			EventType:       params.EventType,
			PayloadBytes:    payloadCopy,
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
		if err := q.InsertReplayEvent(ctx, sqlcgen.InsertReplayEventParams{
			TenantID:         params.TenantID,
			RunID:            params.RunID,
			RunSeq:           allocatedSeq,
			EventID:          eventID,
			EventType:        params.EventType,
			ServerEventBytes: serverEventCopy,
			RecordedAtUs:     ts,
			RetainUntilUs:    retainUntilUs,
		}); err != nil {
			return mapSQLiteError(err)
		}

		if s.afterEmitHook != nil {
			if err := s.afterEmitHook(ctx, tx); err != nil {
				return err
			}
		}

		result = ports.EmitResult{
			Event: ports.Event{
				EventID:      eventID,
				TenantID:     params.TenantID,
				RunID:        params.RunID,
				RunSeq:       allocatedSeq,
				EventType:    params.EventType,
				OccurredAtUs: ts,
				Payload:      nonNilCopy(payloadCopy),
			},
			Run:  toPortRunFields(runRow.TenantID, runRow.RunID, runRow.Status, runRow.NextRunSeq, runRow.CreatedAtUs, runRow.UpdatedAtUs),
			Node: emittedNode,
		}
		return nil
	})
	if err != nil {
		return ports.EmitResult{}, err
	}

	// Notify dispatcher strictly after commit so reader pool sees committed rows.
	s.wakeupMu.RLock()
	wakeup := s.wakeupFn
	s.wakeupMu.RUnlock()
	if wakeup != nil {
		wakeup()
	}

	return result, nil
}

func (s *ControlPlaneStore) ReplayAfter(ctx context.Context, params ports.ReplayAfterParams) ([]ports.Event, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("sqlite control plane store db must not be nil")
	}
	if err := validateTenantID(params.TenantID); err != nil {
		return nil, err
	}
	if err := validateBinaryUUID("run_id", params.RunID); err != nil {
		return nil, err
	}
	if params.AfterRunSeq < 0 {
		return nil, fmt.Errorf("%w: after_run_seq must be >= 0", ports.ErrInvalidInput)
	}

	limit := params.Limit
	if limit <= 0 {
		limit = ports.DefaultReplayLimit
	}
	if limit > ports.MaxReplayLimit {
		limit = ports.MaxReplayLimit
	}

	// Read-only TX gives WAL snapshot consistency between bounds check and row fetch.
	tx, err := s.db.Reader().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin replay read tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	q := sqlcgen.New(tx)
	bounds, err := q.GetRunReplayBounds(ctx, sqlcgen.GetRunReplayBoundsParams{
		TenantID: params.TenantID,
		RunID:    params.RunID,
	})
	if err != nil {
		return nil, mapSQLiteError(err)
	}
	if params.AfterRunSeq < bounds.MinRetainedRunSeq-1 {
		return nil, ports.ErrResyncRequired
	}

	rows, err := q.FetchReplayAfter(ctx, sqlcgen.FetchReplayAfterParams{
		TenantID:    params.TenantID,
		RunID:       params.RunID,
		AfterRunSeq: params.AfterRunSeq,
		RowLimit:    int64(limit),
	})
	if err != nil {
		return nil, mapSQLiteError(err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit replay read tx: %w", err)
	}
	committed = true

	events := make([]ports.Event, len(rows))
	for i, r := range rows {
		events[i] = ports.Event{
			EventID:      r.EventID,
			TenantID:     r.TenantID,
			RunID:        r.RunID,
			RunSeq:       r.RunSeq,
			EventType:    r.EventType,
			OccurredAtUs: r.RecordedAtUs,
			Payload:      nonNilCopy(r.ServerEventBytes),
		}
	}
	return events, nil
}

func (s *ControlPlaneStore) GetOutboxHealth(ctx context.Context, nowUs int64) (ports.OutboxHealth, error) {
	if s == nil || s.db == nil {
		return ports.OutboxHealth{}, errors.New("sqlite control plane store db must not be nil")
	}
	if nowUs <= 0 {
		nowUs = time.Now().UTC().UnixMicro()
	}

	row, err := sqlcgen.New(s.db.Reader()).GetOutboxHealth(ctx)
	if err != nil {
		return ports.OutboxHealth{}, mapSQLiteError(err)
	}

	var oldestAgeUs int64
	if row.PendingCount > 0 && row.OldestPendingCreatedAtUs > 0 && nowUs > row.OldestPendingCreatedAtUs {
		oldestAgeUs = nowUs - row.OldestPendingCreatedAtUs
	}

	return ports.OutboxHealth{
		PendingCount:       row.PendingCount,
		OldestPendingAgeUs: oldestAgeUs,
		QuarantinedCount:   row.QuarantinedCount,
	}, nil
}

func (s *ControlPlaneStore) FetchDueOutboxBatch(ctx context.Context, nowUs int64, limit int) ([]ports.OutboxRecord, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("sqlite control plane store db must not be nil")
	}
	if nowUs <= 0 {
		nowUs = time.Now().UTC().UnixMicro()
	}
	if limit <= 0 {
		limit = defaultDueOutboxLimit
	}
	if limit > maxDueOutboxLimit {
		limit = maxDueOutboxLimit
	}

	rows, err := sqlcgen.New(s.db.Reader()).FetchDueOutboxBatch(ctx, sqlcgen.FetchDueOutboxBatchParams{
		NowUs:      nowUs,
		BatchLimit: int64(limit),
	})
	if err != nil {
		return nil, mapSQLiteError(err)
	}

	records := make([]ports.OutboxRecord, len(rows))
	for i, r := range rows {
		records[i] = ports.OutboxRecord{
			Event: ports.Event{
				EventID:      r.EventID,
				TenantID:     r.TenantID,
				RunID:        r.RunID,
				RunSeq:       r.RunSeq,
				EventType:    r.EventType,
				OccurredAtUs: r.OccurredAtUs,
				Payload:      nonNilCopy(r.PayloadBytes),
			},
			Status:          ports.OutboxStatus(r.Status),
			Attempts:        r.Attempts,
			NextAttemptAtUs: r.NextAttemptAtUs,
			LastError:       r.LastError,
			CreatedAtUs:     r.CreatedAtUs,
			DispatchedAtUs:  r.DispatchedAtUs,
		}
	}
	return records, nil
}

func (s *ControlPlaneStore) ApplyOutboxBatchOutcomes(ctx context.Context, outcomes []ports.OutboxOutcome) error {
	if s == nil || s.db == nil {
		return errors.New("sqlite control plane store db must not be nil")
	}
	if len(outcomes) == 0 {
		return nil
	}
	for _, o := range outcomes {
		if err := validateBinaryUUID("event_id", o.EventID); err != nil {
			return err
		}
		switch o.Kind {
		case ports.OutcomeDispatched:
			if o.DispatchedAtUs < 0 {
				return fmt.Errorf("%w: dispatched_at_us must be >= 0", ports.ErrInvalidInput)
			}
		case ports.OutcomeRetry:
			if o.NextAttemptAtUs < 0 {
				return fmt.Errorf("%w: next_attempt_at_us must be >= 0", ports.ErrInvalidInput)
			}
		case ports.OutcomeQuarantined:
		default:
			return fmt.Errorf("%w: invalid outbox outcome kind %d", ports.ErrInvalidInput, o.Kind)
		}
	}

	return s.db.WithBackgroundWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		q := sqlcgen.New(tx)
		for _, o := range outcomes {
			switch o.Kind {
			case ports.OutcomeDispatched:
				dispatchedAtUs := o.DispatchedAtUs
				if dispatchedAtUs == 0 {
					dispatchedAtUs = time.Now().UTC().UnixMicro()
				}
				if _, err := q.MarkOutboxDispatched(ctx, sqlcgen.MarkOutboxDispatchedParams{
					DispatchedAtUs: dispatchedAtUs,
					EventID:        o.EventID,
				}); err != nil {
					return mapSQLiteError(err)
				}
			case ports.OutcomeRetry:
				if _, err := q.RescheduleOutboxRetry(ctx, sqlcgen.RescheduleOutboxRetryParams{
					NextAttemptAtUs: o.NextAttemptAtUs,
					LastError:       o.LastError,
					EventID:         o.EventID,
				}); err != nil {
					return mapSQLiteError(err)
				}
			case ports.OutcomeQuarantined:
				if _, err := q.QuarantineOutboxEvent(ctx, sqlcgen.QuarantineOutboxEventParams{
					LastError: o.LastError,
					EventID:   o.EventID,
				}); err != nil {
					return mapSQLiteError(err)
				}
			}
		}
		return nil
	})
}

func (s *ControlPlaneStore) PurgeExpiredReplayBatch(ctx context.Context, nowUs int64, limit int) (int64, error) {
	if s == nil || s.db == nil {
		return 0, errors.New("sqlite control plane store db must not be nil")
	}
	if nowUs <= 0 {
		nowUs = time.Now().UTC().UnixMicro()
	}
	if limit <= 0 {
		limit = ports.DefaultReplayLimit
	}
	if limit > ports.MaxReplayLimit {
		limit = ports.MaxReplayLimit
	}

	// Peek on reader pool so idle purge ticks acquire zero writer lock.
	candidates, err := sqlcgen.New(s.db.Reader()).SelectExpiredReplayBatch(ctx, sqlcgen.SelectExpiredReplayBatchParams{
		NowUs:      nowUs,
		BatchLimit: int64(limit),
	})
	if err != nil {
		return 0, mapSQLiteError(err)
	}
	if len(candidates) == 0 {
		return 0, nil
	}

	var deleted int64
	err = s.db.WithBackgroundWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		q := sqlcgen.New(tx)
		expired, err := q.SelectExpiredReplayBatch(ctx, sqlcgen.SelectExpiredReplayBatchParams{
			NowUs:      nowUs,
			BatchLimit: int64(limit),
		})
		if err != nil {
			return mapSQLiteError(err)
		}
		if len(expired) == 0 {
			return nil
		}

		maxPurgedSeq := make(map[runKey]int64)
		runOrder := make([]runKey, 0)
		for _, row := range expired {
			n, err := q.DeleteReplayEvent(ctx, sqlcgen.DeleteReplayEventParams{
				TenantID: row.TenantID,
				RunID:    row.RunID,
				RunSeq:   row.RunSeq,
			})
			if err != nil {
				return mapSQLiteError(err)
			}
			if n == 0 {
				continue
			}
			deleted += n
			key := runKey{tenantID: row.TenantID, runID: row.RunID}
			if prev, exists := maxPurgedSeq[key]; !exists {
				maxPurgedSeq[key] = row.RunSeq
				runOrder = append(runOrder, key)
			} else if row.RunSeq > prev {
				maxPurgedSeq[key] = row.RunSeq
			}
		}

		for _, key := range runOrder {
			if _, err := q.AdvanceMinRetainedRunSeq(ctx, sqlcgen.AdvanceMinRetainedRunSeqParams{
				MinRetainedRunSeq: maxPurgedSeq[key] + 1,
				TenantID:          key.tenantID,
				RunID:             key.runID,
			}); err != nil {
				return mapSQLiteError(err)
			}
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return deleted, nil
}

func (s *ControlPlaneStore) PurgeDispatchedOutboxBatch(ctx context.Context, cutoffUs int64, limit int) (int64, error) {
	if s == nil || s.db == nil {
		return 0, errors.New("sqlite control plane store db must not be nil")
	}
	if cutoffUs <= 0 {
		return 0, nil
	}
	if limit <= 0 {
		limit = ports.DefaultReplayLimit
	}
	if limit > ports.MaxReplayLimit {
		limit = ports.MaxReplayLimit
	}

	// Idle check on reader pool avoids acquiring writeMu when nothing is past cutoff.
	hasDue, err := sqlcgen.New(s.db.Reader()).HasDueDispatchedOutbox(ctx, cutoffUs)
	if err != nil {
		return 0, mapSQLiteError(err)
	}
	if !hasDue {
		return 0, nil
	}

	var deleted int64
	err = s.db.WithBackgroundWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		n, err := sqlcgen.New(tx).PurgeDispatchedOutbox(ctx, sqlcgen.PurgeDispatchedOutboxParams{
			CutoffUs:   cutoffUs,
			BatchLimit: int64(limit),
		})
		if err != nil {
			return mapSQLiteError(err)
		}
		deleted = n
		return nil
	})
	if err != nil {
		return 0, err
	}
	return deleted, nil
}

func (s *ControlPlaneStore) HasHotWrites() bool {
	return s != nil && s.db != nil && s.db.HasHotWrites()
}

func validateAtomicEmitParams(params ports.AtomicEmitParams) error {
	if err := validateTenantID(params.TenantID); err != nil {
		return err
	}
	if err := validateBinaryUUID("run_id", params.RunID); err != nil {
		return err
	}
	if !params.EventID.IsZero() {
		if err := validateBinaryUUID("event_id", params.EventID); err != nil {
			return err
		}
	}
	if params.EventType == "" {
		return fmt.Errorf("%w: event_type must not be empty", ports.ErrInvalidInput)
	}
	if params.OccurredAtUs < 0 {
		return fmt.Errorf("%w: occurred_at_us must be >= 0", ports.ErrInvalidInput)
	}
	if params.MaxOutboxPending < 0 {
		return fmt.Errorf("%w: max_outbox_pending must be >= 0", ports.ErrInvalidInput)
	}
	if params.ReplayRetention != 0 && params.ReplayRetention < ports.MinReplayRetention {
		return fmt.Errorf("%w: replay_retention must be >= %v", ports.ErrInvalidInput, ports.MinReplayRetention)
	}
	if params.Run != nil {
		if params.Run.Create {
			if params.Run.ExpectedStatus != nil {
				return fmt.Errorf("%w: cannot combine run.create with run.expected_status", ports.ErrInvalidInput)
			}
			if _, _, err := resolveRunMutationStates(params.Run, true); err != nil {
				return err
			}
		} else {
			if params.Run.ExpectedStatus != nil {
				if !params.Run.ExpectedStatus.Valid() {
					return fmt.Errorf("%w: invalid expected run status %q", ports.ErrInvalidInput, *params.Run.ExpectedStatus)
				}
				if params.Run.Status == "" && params.Run.RunState == "" {
					return fmt.Errorf("%w: run.status required when run.expected_status is set", ports.ErrInvalidInput)
				}
			}
			if _, _, err := resolveRunMutationStates(params.Run, false); err != nil {
				return err
			}
		}
	}
	if params.Node != nil {
		if err := validateBinaryUUID("node_id", params.Node.NodeID); err != nil {
			return err
		}
		if !params.Node.State.Valid() {
			return fmt.Errorf("%w: invalid node state %q", ports.ErrInvalidInput, params.Node.State)
		}
		if params.Node.InfraRetries < 0 {
			return fmt.Errorf("%w: node.infra_retries must be >= 0", ports.ErrInvalidInput)
		}
	}
	return nil
}

func applyRunMutation(
	ctx context.Context,
	q *sqlcgen.Queries,
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
	mut *ports.RunMutation,
	ts int64,
) error {
	status, runState, err := resolveRunMutationStates(mut, mut.Create)
	if err != nil {
		return err
	}
	if mut.Create {
		if _, err := q.CreateRunWithState(ctx, sqlcgen.CreateRunWithStateParams{
			TenantID:    tenantID,
			RunID:       runID,
			Status:      string(status),
			RunState:    string(runState),
			NextRunSeq:  1,
			CreatedAtUs: ts,
			UpdatedAtUs: ts,
		}); err != nil {
			return mapSQLiteError(err)
		}
		return nil
	}
	if status == "" {
		return nil
	}
	if mut.ExpectedStatus == nil {
		if _, err := q.UpdateRunStatusAndState(ctx, sqlcgen.UpdateRunStatusAndStateParams{
			Status:      string(status),
			RunState:    string(runState),
			UpdatedAtUs: ts,
			TenantID:    tenantID,
			RunID:       runID,
		}); err != nil {
			return mapSQLiteError(err)
		}
		return nil
	}
	_, err = q.UpdateRunStatusAndStateIfExpected(ctx, sqlcgen.UpdateRunStatusAndStateIfExpectedParams{
		Status:         string(status),
		RunState:       string(runState),
		UpdatedAtUs:    ts,
		TenantID:       tenantID,
		RunID:          runID,
		ExpectedStatus: string(*mut.ExpectedStatus),
	})
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return mapSQLiteError(err)
	}
	if _, getErr := q.GetRun(ctx, sqlcgen.GetRunParams{
		TenantID: tenantID,
		RunID:    runID,
	}); getErr != nil {
		return mapSQLiteError(getErr)
	}
	return fmt.Errorf("%w: run status does not match expected %q", ports.ErrConflict, *mut.ExpectedStatus)
}

func resolveRunMutationStates(mut *ports.RunMutation, create bool) (ports.RunStatus, ports.RunState, error) {
	if mut.Status != "" && !mut.Status.Valid() {
		return "", "", fmt.Errorf("%w: invalid run status %q", ports.ErrInvalidInput, mut.Status)
	}
	if mut.RunState != "" && !mut.RunState.Valid() {
		return "", "", fmt.Errorf("%w: invalid run_state %q", ports.ErrInvalidInput, mut.RunState)
	}
	if mut.Status == "" && mut.RunState == "" {
		if create {
			return ports.RunStatusPending, ports.RunStateQueued, nil
		}
		return "", "", nil
	}
	if mut.RunState != "" {
		derived := statusForRunState(mut.RunState)
		if mut.Status != "" && mut.Status != derived {
			return "", "", fmt.Errorf("%w: run status %q inconsistent with run_state %q", ports.ErrInvalidInput, mut.Status, mut.RunState)
		}
		return derived, mut.RunState, nil
	}
	return mut.Status, runStateForStatus(mut.Status), nil
}

func statusForRunState(st ports.RunState) ports.RunStatus {
	switch st {
	case ports.RunStateQueued:
		return ports.RunStatusPending
	case ports.RunStatePlanning,
		ports.RunStateAwaitingHuman,
		ports.RunStateRunning,
		ports.RunStateVerifying,
		ports.RunStateIntegrating,
		ports.RunStateFrozenEmergency,
		ports.RunStateFrozenNeedsRetry:
		return ports.RunStatusRunning
	case ports.RunStateCompleted:
		return ports.RunStatusCompleted
	case ports.RunStateFailedTerminal:
		return ports.RunStatusFailed
	case ports.RunStateCancelled:
		return ports.RunStatusCancelled
	default:
		return ""
	}
}

func runStateForStatus(s ports.RunStatus) ports.RunState {
	switch s {
	case ports.RunStatusPending:
		return ports.RunStateQueued
	case ports.RunStatusRunning:
		return ports.RunStateRunning
	case ports.RunStatusCompleted:
		return ports.RunStateCompleted
	case ports.RunStatusFailed:
		return ports.RunStateFailedTerminal
	case ports.RunStatusCancelled:
		return ports.RunStateCancelled
	default:
		return ""
	}
}

// nonNilCopy ensures BLOB NOT NULL columns never receive nil slices mapped to SQL NULL.
func nonNilCopy(b []byte) []byte {
	if len(b) == 0 {
		return []byte{}
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}
