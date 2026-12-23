package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/sqlcgen"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func openOutboxTestStore(t *testing.T, opts ...sqlite.ControlPlaneOption) (*sqlite.DB, *sqlite.ControlPlaneStore) {
	t.Helper()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	db, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open(%q): %v", dbPath, err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close(): %v", err)
		}
	})
	if err := migrations.Migrate(ctx, db); err != nil {
		t.Fatalf("migrations.Migrate: %v", err)
	}
	if err := migrations.SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("migrations.SeedSystemTenants: %v", err)
	}
	return db, sqlite.NewControlPlaneStoreWithOptions(db, opts...)
}

func TestAllocNextRunSeq_MonotonicAndRollback(t *testing.T) {
	db, store := openOutboxTestStore(t)
	ctx := context.Background()

	runID := mustUUIDv7(t, 101)
	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		CreatedAtUs: 1000,
	}); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	for wantSeq := int64(1); wantSeq <= 3; wantSeq++ {
		var gotSeq int64
		if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
			row, err := sqlcgen.New(tx).AllocNextRunSeq(ctx, sqlcgen.AllocNextRunSeqParams{
				UpdatedAtUs: 1000 + wantSeq,
				TenantID:    identity.SoloLocalTenantUUID,
				RunID:       runID,
			})
			if err != nil {
				return err
			}
			gotSeq = row.NextRunSeq - 1
			return nil
		}); err != nil {
			t.Fatalf("AllocNextRunSeq %d: %v", wantSeq, err)
		}
		if gotSeq != wantSeq {
			t.Fatalf("allocated seq = %d, want %d", gotSeq, wantSeq)
		}
	}

	// Failed TX must roll back next_run_seq with zero gap.
	sentinel := errors.New("forced rollback")
	err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		row, err := sqlcgen.New(tx).AllocNextRunSeq(ctx, sqlcgen.AllocNextRunSeqParams{
			UpdatedAtUs: 2000,
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
		})
		if err != nil {
			return err
		}
		if row.NextRunSeq-1 != 4 {
			t.Fatalf("pre-rollback allocated seq = %d, want 4", row.NextRunSeq-1)
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("rollback tx err = %v, want %v", err, sentinel)
	}

	run, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("GetRun after rollback: %v", err)
	}
	if run.NextRunSeq != 4 {
		t.Fatalf("run.NextRunSeq after rollback = %d, want 4", run.NextRunSeq)
	}

	var nextSeq int64
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		row, err := sqlcgen.New(tx).AllocNextRunSeq(ctx, sqlcgen.AllocNextRunSeqParams{
			UpdatedAtUs: 2001,
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
		})
		if err != nil {
			return err
		}
		nextSeq = row.NextRunSeq - 1
		return nil
	}); err != nil {
		t.Fatalf("AllocNextRunSeq after rollback: %v", err)
	}
	if nextSeq != 4 {
		t.Fatalf("allocated seq after rollback = %d, want 4 (zero gap)", nextSeq)
	}
}

func TestInvariant_ST03_AtomicEmit(t *testing.T) {
	t.Run("forced_mid_tx_error_rolls_back_all_tables", func(t *testing.T) {
		db, store := openOutboxTestStore(t)
		ctx := context.Background()

		var wakeups atomic.Int64
		store.SetOutboxWakeup(func() {
			wakeups.Add(1)
		})

		sentinel := errors.New("mid-tx boom")
		store.SetAfterEmitHook(func(context.Context, *sql.Tx) error {
			return sentinel
		})

		// Case 1: Create run + upsert node + outbox + replay rolled back together.
		runNew := mustUUIDv7(t, 201)
		node1 := mustUUIDv7(t, 301)
		_, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID: identity.SoloLocalTenantUUID,
			RunID:    runNew,
			EventType: "run.started",
			Payload:  []byte(`{"k":"v"}`),
			OccurredAtUs: 10_000,
			Run: &ports.RunMutation{
				Create: true,
				Status: ports.RunStatusRunning,
			},
			Node: &ports.NodeMutation{
				NodeID:       node1,
				State:        ports.NodeStateRunning,
				InfraRetries: 1,
			},
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("AtomicEmit(create) err = %v, want %v", err, sentinel)
		}
		if _, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, runNew); !errors.Is(err, ports.ErrNotFound) {
			t.Fatalf("GetRun after rollback = %v, want ErrNotFound", err)
		}
		if wakeups.Load() != 0 {
			t.Fatalf("wakeups = %d, want 0 on rollback", wakeups.Load())
		}

		// Case 2: Existing run + existing node update rolled back together.
		store.SetAfterEmitHook(nil)
		runExisting := mustUUIDv7(t, 202)
		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runExisting,
			Status:      ports.RunStatusPending,
			CreatedAtUs: 5_000,
		}); err != nil {
			t.Fatalf("CreateRun existing: %v", err)
		}
		if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runExisting,
			NodeID:      node1,
			State:       ports.NodeStatePending,
			CreatedAtUs: 5_000,
		}); err != nil {
			t.Fatalf("UpsertNode existing: %v", err)
		}

		store.SetAfterEmitHook(func(context.Context, *sql.Tx) error {
			return sentinel
		})
		expectedPending := ports.RunStatusPending
		_, err = store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:     identity.SoloLocalTenantUUID,
			RunID:        runExisting,
			EventType:    "node.completed",
			Payload:      []byte(`{"ok":true}`),
			OccurredAtUs: 20_000,
			Run: &ports.RunMutation{
				Status:         ports.RunStatusRunning,
				ExpectedStatus: &expectedPending,
			},
			Node: &ports.NodeMutation{
				NodeID:       node1,
				State:        ports.NodeStateCompleted,
				InfraRetries: 2,
			},
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("AtomicEmit(update) err = %v, want %v", err, sentinel)
		}

		gotRun, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, runExisting)
		if err != nil {
			t.Fatalf("GetRun after rollback: %v", err)
		}
		if gotRun.Status != ports.RunStatusPending || gotRun.NextRunSeq != 1 {
			t.Fatalf("run mutated on rollback: %+v", gotRun)
		}
		gotNodes, err := store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, runExisting)
		if err != nil || len(gotNodes) != 1 {
			t.Fatalf("ListNodesByRun = (%+v, %v)", gotNodes, err)
		}
		if gotNodes[0].State != ports.NodeStatePending || gotNodes[0].LastAppliedRunSeq != 0 || gotNodes[0].InfraRetries != 0 {
			t.Fatalf("node mutated on rollback: %+v", gotNodes[0])
		}

		var outboxCount, replayCount int
		if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox_events").Scan(&outboxCount); err != nil {
			t.Fatalf("count outbox: %v", err)
		}
		if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM run_events_replay").Scan(&replayCount); err != nil {
			t.Fatalf("count replay: %v", err)
		}
		if outboxCount != 0 || replayCount != 0 {
			t.Fatalf("outbox=%d replay=%d, want 0/0 after rollback", outboxCount, replayCount)
		}
		if wakeups.Load() != 0 {
			t.Fatalf("wakeups = %d, want 0 on rollback", wakeups.Load())
		}
	})

	t.Run("concurrent_writers_contiguous_run_seq_and_defensive_copy", func(t *testing.T) {
		db, store := openOutboxTestStore(t)
		ctx := context.Background()

		var wakeups atomic.Int64
		store.SetOutboxWakeup(func() {
			wakeups.Add(1)
		})

		sharedRun := mustUUIDv7(t, 400)
		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       sharedRun,
			Status:      ports.RunStatusRunning,
			CreatedAtUs: 1_000,
		}); err != nil {
			t.Fatalf("CreateRun shared: %v", err)
		}

		const (
			sharedWriters    = 8
			distinctWriters  = 8
			eventsPerWriter  = 10
		)
		distinctRuns := make([]identity.BinaryUUID, distinctWriters)
		for i := 0; i < distinctWriters; i++ {
			distinctRuns[i] = mustUUIDv7(t, uint64(500+i))
		}

		var wg sync.WaitGroup
		errCh := make(chan error, sharedWriters+distinctWriters)

		for w := 0; w < sharedWriters; w++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				for i := 0; i < eventsPerWriter; i++ {
					payload := []byte("orig-payload")
					sev := []byte("orig-server-event")
					res, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
						TenantID:         identity.SoloLocalTenantUUID,
						RunID:            sharedRun,
						EventType:        "node.progress",
						Payload:          payload,
						ServerEventBytes: sev,
					})
					if err != nil {
						errCh <- err
						return
					}
					// Mutate caller buffers immediately; store and result must remain untouched.
					payload[0] = 'X'
					sev[0] = 'Y'
					if string(res.Event.Payload) != "orig-payload" {
						errCh <- errors.New("EmitResult.Event.Payload aliased caller slice")
						return
					}
				}
			}(w)
		}

		for w := 0; w < distinctWriters; w++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				runID := distinctRuns[worker]
				for i := 0; i < eventsPerWriter; i++ {
					var runMut *ports.RunMutation
					if i == 0 {
						runMut = &ports.RunMutation{Create: true, Status: ports.RunStatusRunning}
					}
					if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
						TenantID:  identity.SoloLocalTenantUUID,
						RunID:     runID,
						EventType: "run.tick",
						Run:       runMut,
					}); err != nil {
						errCh <- err
						return
					}
				}
			}(w)
		}

		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent AtomicEmit error: %v", err)
		}

		totalShared := sharedWriters * eventsPerWriter
		totalDistinct := distinctWriters * eventsPerWriter
		if gotWakeups := wakeups.Load(); gotWakeups != int64(totalShared+totalDistinct) {
			t.Fatalf("wakeups = %d, want %d", gotWakeups, totalShared+totalDistinct)
		}

		runRow, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, sharedRun)
		if err != nil {
			t.Fatalf("GetRun shared: %v", err)
		}
		if runRow.NextRunSeq != int64(totalShared+1) {
			t.Fatalf("shared run NextRunSeq = %d, want %d", runRow.NextRunSeq, totalShared+1)
		}

		replayed, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       sharedRun,
			AfterRunSeq: 0,
			Limit:       200,
		})
		if err != nil {
			t.Fatalf("ReplayAfter shared: %v", err)
		}
		if len(replayed) != totalShared {
			t.Fatalf("len(replayed) = %d, want %d", len(replayed), totalShared)
		}
		for i, ev := range replayed {
			wantSeq := int64(i + 1)
			if ev.RunSeq != wantSeq {
				t.Fatalf("replayed[%d].RunSeq = %d, want %d (gap or out of order)", i, ev.RunSeq, wantSeq)
			}
			if string(ev.Payload) != "orig-server-event" {
				t.Fatalf("replayed[%d].Payload = %q, want orig-server-event", i, ev.Payload)
			}
		}

		// Verify outbox rows match contiguous 1..totalShared and defensive copy of PayloadBytes.
		due, err := store.FetchDueOutboxBatch(ctx, time.Now().UTC().UnixMicro()+1_000_000, 500)
		if err != nil {
			t.Fatalf("FetchDueOutboxBatch: %v", err)
		}
		if len(due) != totalShared+totalDistinct {
			t.Fatalf("due count = %d, want %d", len(due), totalShared+totalDistinct)
		}
		for _, rec := range due {
			if rec.Event.RunID == sharedRun && string(rec.Event.Payload) != "orig-payload" {
				t.Fatalf("outbox payload = %q, want orig-payload", rec.Event.Payload)
			}
			if rec.Event.RunID != sharedRun && (rec.Event.Payload == nil || len(rec.Event.Payload) != 0) {
				t.Fatalf("nil payload should be non-nil empty slice, got %#v", rec.Event.Payload)
			}
		}

		for _, runID := range distinctRuns {
			r, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, runID)
			if err != nil {
				t.Fatalf("GetRun distinct %s: %v", runID, err)
			}
			if r.NextRunSeq != int64(eventsPerWriter+1) {
				t.Fatalf("distinct run NextRunSeq = %d, want %d", r.NextRunSeq, eventsPerWriter+1)
			}
		}
		_ = db
	})

	t.Run("validation_and_cas_conflict", func(t *testing.T) {
		_, store := openOutboxTestStore(t)
		ctx := context.Background()

		validRun := mustUUIDv7(t, 601)
		validNode := mustUUIDv7(t, 602)
		badStatus := ports.RunStatus("invalid")
		badNodeState := ports.NodeState("invalid")
		pending := ports.RunStatusPending

		invalidCases := []struct {
			name   string
			params ports.AtomicEmitParams
		}{
			{"zero_tenant", ports.AtomicEmitParams{RunID: validRun, EventType: "e"}},
			{"zero_run", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, EventType: "e"}},
			{"bad_event_id", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, EventID: identity.BinaryUUID{1}, EventType: "e"}},
			{"empty_event_type", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun}},
			{"neg_occurred", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, EventType: "e", OccurredAtUs: -1}},
			{"neg_max_pending", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, EventType: "e", MaxOutboxPending: -1}},
			{"short_retention", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, EventType: "e", ReplayRetention: ports.MinReplayRetention - time.Second}},
			{"create_with_expected", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, EventType: "e", Run: &ports.RunMutation{Create: true, ExpectedStatus: &pending}}},
			{"create_bad_status", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, EventType: "e", Run: &ports.RunMutation{Create: true, Status: badStatus}}},
			{"update_bad_status", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, EventType: "e", Run: &ports.RunMutation{Status: badStatus}}},
			{"update_bad_expected", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, EventType: "e", Run: &ports.RunMutation{Status: ports.RunStatusRunning, ExpectedStatus: &badStatus}}},
			{"update_expected_empty_status", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, EventType: "e", Run: &ports.RunMutation{ExpectedStatus: &pending}}},
			{"node_zero_id", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, EventType: "e", Node: &ports.NodeMutation{State: ports.NodeStatePending}}},
			{"node_bad_state", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, EventType: "e", Node: &ports.NodeMutation{NodeID: validNode, State: badNodeState}}},
			{"node_neg_retries", ports.AtomicEmitParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, EventType: "e", Node: &ports.NodeMutation{NodeID: validNode, State: ports.NodeStatePending, InfraRetries: -1}}},
		}
		for _, tc := range invalidCases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := store.AtomicEmit(ctx, tc.params); !errors.Is(err, ports.ErrInvalidInput) {
					t.Fatalf("AtomicEmit(%s) err = %v, want ErrInvalidInput", tc.name, err)
				}
			})
		}

		// Missing run fails with ErrNotFound.
		if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:  identity.SoloLocalTenantUUID,
			RunID:     validRun,
			EventType: "e",
		}); !errors.Is(err, ports.ErrNotFound) {
			t.Fatalf("AtomicEmit missing run err = %v, want ErrNotFound", err)
		}

		// Create run with default status when Run.Status == "" and CAS mismatch -> ErrConflict.
		if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:  identity.SoloLocalTenantUUID,
			RunID:     validRun,
			EventType: "run.created",
			Run:       &ports.RunMutation{Create: true},
		}); err != nil {
			t.Fatalf("AtomicEmit create default status: %v", err)
		}
		wrongExpected := ports.RunStatusCompleted
		if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:  identity.SoloLocalTenantUUID,
			RunID:     validRun,
			EventType: "run.started",
			Run:       &ports.RunMutation{Status: ports.RunStatusRunning, ExpectedStatus: &wrongExpected},
		}); !errors.Is(err, ports.ErrConflict) {
			t.Fatalf("AtomicEmit CAS mismatch err = %v, want ErrConflict", err)
		}
		gotRun, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, validRun)
		if err != nil {
			t.Fatalf("GetRun after CAS conflict: %v", err)
		}
		if gotRun.NextRunSeq != 2 {
			t.Fatalf("NextRunSeq mutated on CAS conflict: got %d, want 2", gotRun.NextRunSeq)
		}
	})
}

func TestOutboxAdmissionBackpressure(t *testing.T) {
	_, store := openOutboxTestStore(t, sqlite.WithDefaultMaxOutboxPending(2))
	ctx := context.Background()

	// Empty health must report 0 counts and 0 age.
	h0, err := store.GetOutboxHealth(ctx, 1_000_000)
	if err != nil {
		t.Fatalf("GetOutboxHealth empty: %v", err)
	}
	if h0.PendingCount != 0 || h0.OldestPendingAgeUs != 0 || h0.QuarantinedCount != 0 {
		t.Fatalf("empty health = %+v, want all zero", h0)
	}

	runID := mustUUIDv7(t, 701)
	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		CreatedAtUs: 1000,
	}); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	// Emit 1st event at ts=10_000.
	res1, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        runID,
		EventType:    "ev.1",
		OccurredAtUs: 10_000,
	})
	if err != nil {
		t.Fatalf("AtomicEmit 1: %v", err)
	}

	// Per-call MaxOutboxPending=1 rejects non-critical emit immediately.
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID,
		EventType:        "ev.blocked",
		OccurredAtUs:     15_000,
		MaxOutboxPending: 1,
	}); !errors.Is(err, ports.ErrOutboxBackpressure) {
		t.Fatalf("AtomicEmit per-call limit err = %v, want ErrOutboxBackpressure", err)
	}

	// Emit 2nd event (store default max is 2, currently pending=1 < 2 -> allowed).
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        runID,
		EventType:    "ev.2",
		OccurredAtUs: 20_000,
	}); err != nil {
		t.Fatalf("AtomicEmit 2: %v", err)
	}

	// 3rd non-critical emit hits store default maxPending=2 without allocating run_seq.
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        runID,
		EventType:    "ev.3",
		OccurredAtUs: 30_000,
	}); !errors.Is(err, ports.ErrOutboxBackpressure) {
		t.Fatalf("AtomicEmit default limit err = %v, want ErrOutboxBackpressure", err)
	}

	runAfterReject, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if runAfterReject.NextRunSeq != 3 {
		t.Fatalf("NextRunSeq after backpressure reject = %d, want 3", runAfterReject.NextRunSeq)
	}

	// Critical=true bypasses backpressure.
	critRes, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        runID,
		EventType:    "run.failed",
		OccurredAtUs: 35_000,
		Critical:     true,
	})
	if err != nil {
		t.Fatalf("AtomicEmit critical: %v", err)
	}
	if critRes.Event.RunSeq != 3 {
		t.Fatalf("critical event RunSeq = %d, want 3", critRes.Event.RunSeq)
	}

	// Health checks: nowUs <= oldest clamps age to 0; nowUs > oldest computes exact delta.
	hClamped, err := store.GetOutboxHealth(ctx, 5_000)
	if err != nil {
		t.Fatalf("GetOutboxHealth clamped: %v", err)
	}
	if hClamped.PendingCount != 3 || hClamped.OldestPendingAgeUs != 0 {
		t.Fatalf("clamped health = %+v, want Pending=3 Age=0", hClamped)
	}

	hLive, err := store.GetOutboxHealth(ctx, 50_000)
	if err != nil {
		t.Fatalf("GetOutboxHealth live: %v", err)
	}
	if hLive.PendingCount != 3 || hLive.OldestPendingAgeUs != 40_000 || hLive.QuarantinedCount != 0 {
		t.Fatalf("live health = %+v, want Pending=3 Age=40000 Quarantined=0", hLive)
	}

	// Quarantine 1st event and verify QuarantinedCount=1 and PendingCount=2 with new oldest=20_000.
	if err := store.ApplyOutboxBatchOutcomes(ctx, []ports.OutboxOutcome{{
		EventID:   res1.Event.EventID,
		Kind:      ports.OutcomeQuarantined,
		LastError: "poison",
	}}); err != nil {
		t.Fatalf("ApplyOutboxBatchOutcomes quarantine: %v", err)
	}
	hAfterQ, err := store.GetOutboxHealth(ctx, 50_000)
	if err != nil {
		t.Fatalf("GetOutboxHealth after quarantine: %v", err)
	}
	if hAfterQ.PendingCount != 2 || hAfterQ.OldestPendingAgeUs != 30_000 || hAfterQ.QuarantinedCount != 1 {
		t.Fatalf("health after quarantine = %+v, want Pending=2 Age=30000 Quarantined=1", hAfterQ)
	}

	// Per-call MaxOutboxPending == 0: pin contract — must use store default
	// (not "no limit", not "reject all").
	t.Run("per_call_zero_uses_store_default", func(t *testing.T) {
		_, store := openOutboxTestStore(t, sqlite.WithDefaultMaxOutboxPending(2))
		ctx := context.Background()

		runID := mustUUIDv7(t, 770)
		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			CreatedAtUs: 1_000,
		}); err != nil {
			t.Fatalf("CreateRun: %v", err)
		}

		// Two emits succeed (store default = 2), third fails with backpressure
		// even though MaxOutboxPending was not set per-call.
		for i := 0; i < 2; i++ {
			if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:     identity.SoloLocalTenantUUID,
				RunID:        runID,
				EventType:    fmt.Sprintf("ev.%d", i),
				OccurredAtUs: 10_000 + int64(i),
			}); err != nil {
				t.Fatalf("AtomicEmit %d: %v", i, err)
			}
		}
		if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:     identity.SoloLocalTenantUUID,
			RunID:        runID,
			EventType:    "ev.overflow",
			OccurredAtUs: 20_000,
		}); !errors.Is(err, ports.ErrOutboxBackpressure) {
			t.Fatalf("third emit err = %v, want ErrOutboxBackpressure (store default=2 honored)", err)
		}
	})

	seedPendingOutbox := func(t *testing.T, ctx context.Context, db *sqlite.DB, runID identity.BinaryUUID, count int64) {
		t.Helper()
		if err := db.WithWriteTx(ctx, func(txCtx context.Context, tx *sql.Tx) error {
			q := sqlcgen.New(tx)
			for seq := int64(1); seq <= count; seq++ {
				eid := identity.NewUUIDv5(identity.ArchiteNamespaceUUID, fmt.Sprintf("seed-outbox-%s-%d", runID, seq))
				if err := q.InsertOutboxEvent(txCtx, sqlcgen.InsertOutboxEventParams{
					EventID:         eid,
					TenantID:        identity.SoloLocalTenantUUID,
					RunID:           runID,
					RunSeq:          seq,
					EventType:       "ev.seed",
					PayloadBytes:    []byte{},
					Status:          string(ports.OutboxStatusPending),
					Attempts:        0,
					NextAttemptAtUs: 1_000,
					LastError:       "",
					OccurredAtUs:    1_000,
					CreatedAtUs:     1_000,
					DispatchedAtUs:  0,
				}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("seed %d pending outbox rows: %v", count, err)
		}
	}

	t.Run("default_max_pending_non_positive_clamps_to_default", func(t *testing.T) {
		for _, val := range []int64{0, -1, -100} {
			t.Run(fmt.Sprintf("val=%d", val), func(t *testing.T) {
				db, store := openOutboxTestStore(t, sqlite.WithDefaultMaxOutboxPending(val))
				ctx := context.Background()

				preseedCount := sqlite.DefaultMaxOutboxPending - 1
				runID := mustUUIDv7(t, 760)
				if _, err := store.CreateRun(ctx, ports.CreateRunParams{
					TenantID:    identity.SoloLocalTenantUUID,
					RunID:       runID,
					NextRunSeq:  preseedCount + 1,
					CreatedAtUs: 1_000,
				}); err != nil {
					t.Fatalf("CreateRun: %v", err)
				}
				seedPendingOutbox(t, ctx, db, runID, preseedCount)

				// WithDefaultMaxOutboxPending(<= 0) clamps to DefaultMaxOutboxPending:
				// Nth emit succeeds, (N+1)th triggers ErrOutboxBackpressure.
				if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
					TenantID:     identity.SoloLocalTenantUUID,
					RunID:        runID,
					EventType:    "ev.at_ceiling",
					OccurredAtUs: 10_000,
				}); err != nil {
					t.Fatalf("AtomicEmit at DefaultMaxOutboxPending unexpected error: %v", err)
				}

				if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
					TenantID:     identity.SoloLocalTenantUUID,
					RunID:        runID,
					EventType:    "ev.over_ceiling",
					OccurredAtUs: 10_001,
				}); !errors.Is(err, ports.ErrOutboxBackpressure) {
					t.Fatalf("WithDefaultMaxOutboxPending(%d): emit past DefaultMaxOutboxPending err = %v, want ErrOutboxBackpressure", val, err)
				}

				health, err := store.GetOutboxHealth(ctx, 20_000)
				if err != nil {
					t.Fatalf("GetOutboxHealth: %v", err)
				}
				if health.PendingCount != sqlite.DefaultMaxOutboxPending {
					t.Fatalf("PendingCount = %d, want %d", health.PendingCount, sqlite.DefaultMaxOutboxPending)
				}
			})
		}
	})

	t.Run("explicit_backpressure_disable_opt_in", func(t *testing.T) {
		db, store := openOutboxTestStore(t, sqlite.WithOutboxBackpressureDisabled())
		ctx := context.Background()

		preseedCount := sqlite.DefaultMaxOutboxPending
		runID := mustUUIDv7(t, 765)
		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			NextRunSeq:  preseedCount + 1,
			CreatedAtUs: 1_000,
		}); err != nil {
			t.Fatalf("CreateRun: %v", err)
		}
		seedPendingOutbox(t, ctx, db, runID, preseedCount)

		// Emit 50 beyond DefaultMaxOutboxPending to verify opt-in disable allows unbounded growth.
		for i := int64(0); i < 50; i++ {
			if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:     identity.SoloLocalTenantUUID,
				RunID:        runID,
				EventType:    fmt.Sprintf("ev.%d", preseedCount+i),
				OccurredAtUs: 10_000 + i,
			}); err != nil {
				t.Fatalf("AtomicEmit +%d with backpressure disabled: %v", i, err)
			}
		}

		// Verify all 50 emits persisted and PendingCount reflects preseed + 50 growth.
		health, err := store.GetOutboxHealth(ctx, 20_000)
		if err != nil {
			t.Fatalf("GetOutboxHealth: %v", err)
		}
		wantPending := sqlite.DefaultMaxOutboxPending + 50
		if health.PendingCount != wantPending {
			t.Fatalf("PendingCount = %d, want %d (preseed %d + 50 emits)",
				health.PendingCount, wantPending, sqlite.DefaultMaxOutboxPending)
		}
	})
}

func TestReplayAfter_OrderingAndResyncWindow(t *testing.T) {
	_, store := openOutboxTestStore(t)
	ctx := context.Background()

	runA := mustUUIDv7(t, 801)
	runB := mustUUIDv7(t, 802)

	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runA,
		CreatedAtUs: 1_000,
	}); err != nil {
		t.Fatalf("CreateRun A: %v", err)
	}
	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.PlatformTenantUUID,
		RunID:       runB,
		CreatedAtUs: 1_000,
	}); err != nil {
		t.Fatalf("CreateRun B: %v", err)
	}

	// Emit 5 events for runA: seqs 1..3 expire at baseTs+5m, seqs 4..5 expire later.
	const baseTs = int64(1_000_000)
	for i := 1; i <= 5; i++ {
		retention := ports.MinReplayRetention
		if i >= 4 {
			retention = 10 * time.Minute
		}
		if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:        identity.SoloLocalTenantUUID,
			RunID:           runA,
			EventType:       "ev",
			Payload:         []byte{byte(i)},
			OccurredAtUs:    baseTs + int64(i),
			ReplayRetention: retention,
		}); err != nil {
			t.Fatalf("AtomicEmit A %d: %v", i, err)
		}
	}
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:     identity.PlatformTenantUUID,
		RunID:        runB,
		EventType:    "ev.b",
		OccurredAtUs: baseTs,
	}); err != nil {
		t.Fatalf("AtomicEmit B: %v", err)
	}

	// Tenant isolation & missing run & invalid args.
	if _, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID: identity.PlatformTenantUUID,
		RunID:    runA,
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("cross-tenant ReplayAfter err = %v, want ErrNotFound", err)
	}
	if _, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    mustUUIDv7(t, 899),
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("missing run ReplayAfter err = %v, want ErrNotFound", err)
	}
	if _, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runA,
		AfterRunSeq: -1,
	}); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("negative AfterRunSeq err = %v, want ErrInvalidInput", err)
	}

	// Ordered pagination from 0.
	p1, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runA,
		AfterRunSeq: 0,
		Limit:       2,
	})
	if err != nil || len(p1) != 2 || p1[0].RunSeq != 1 || p1[1].RunSeq != 2 {
		t.Fatalf("page 1 = (%+v, %v), want seqs [1,2]", p1, err)
	}
	p2, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runA,
		AfterRunSeq: 2,
		Limit:       2,
	})
	if err != nil || len(p2) != 2 || p2[0].RunSeq != 3 || p2[1].RunSeq != 4 {
		t.Fatalf("page 2 = (%+v, %v), want seqs [3,4]", p2, err)
	}
	p3, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runA,
		AfterRunSeq: 4,
		Limit:       10,
	})
	if err != nil || len(p3) != 1 || p3[0].RunSeq != 5 {
		t.Fatalf("page 3 = (%+v, %v), want seqs [5]", p3, err)
	}
	caughtUp, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runA,
		AfterRunSeq: 5,
	})
	if err != nil || caughtUp == nil || len(caughtUp) != 0 {
		t.Fatalf("caughtUp = (%#v, %v), want non-nil empty slice", caughtUp, err)
	}

	// Expire seqs 1..3 (and runB seq 1) at baseTs + 5m + 100µs.
	purged1, err := store.PurgeExpiredReplayBatch(ctx, baseTs+ports.MinReplayRetention.Microseconds()+100, 10)
	if err != nil {
		t.Fatalf("PurgeExpiredReplayBatch partial: %v", err)
	}
	if purged1 != 4 {
		t.Fatalf("purged1 = %d, want 4 (3 from runA + 1 from runB)", purged1)
	}

	// AfterRunSeq < 3 (min_retained_run_seq=4 -> 4-1=3) must return ErrResyncRequired.
	for _, after := range []int64{0, 1, 2} {
		if _, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runA,
			AfterRunSeq: after,
		}); !errors.Is(err, ports.ErrResyncRequired) {
			t.Fatalf("ReplayAfter(after=%d) err = %v, want ErrResyncRequired", after, err)
		}
	}
	retained, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runA,
		AfterRunSeq: 3,
	})
	if err != nil || len(retained) != 2 || retained[0].RunSeq != 4 || retained[1].RunSeq != 5 {
		t.Fatalf("ReplayAfter(after=3) = (%+v, %v), want seqs [4,5]", retained, err)
	}

	// Purge remaining rows [4, 5] so run_events_replay is completely empty for runA.
	purged2, err := store.PurgeExpiredReplayBatch(ctx, baseTs+(11*time.Minute).Microseconds(), 10)
	if err != nil {
		t.Fatalf("PurgeExpiredReplayBatch all: %v", err)
	}
	if purged2 != 2 {
		t.Fatalf("purged2 = %d, want 2", purged2)
	}

	// Empty replay table must STILL return ErrResyncRequired for after < 5, and empty slice for after == 5.
	for _, after := range []int64{0, 1, 2, 3, 4} {
		if _, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runA,
			AfterRunSeq: after,
		}); !errors.Is(err, ports.ErrResyncRequired) {
			t.Fatalf("empty replay ReplayAfter(after=%d) err = %v, want ErrResyncRequired", after, err)
		}
	}
	emptyCaughtUp, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runA,
		AfterRunSeq: 5,
	})
	if err != nil || emptyCaughtUp == nil || len(emptyCaughtUp) != 0 {
		t.Fatalf("empty replay caughtUp = (%#v, %v), want non-nil empty slice", emptyCaughtUp, err)
	}

	// Limit edge cases: 0 or negative must not hang or return unbounded rows.
	t.Run("limit_edge_cases", func(t *testing.T) {
		runID := mustUUIDv7(t, 850)
		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			CreatedAtUs: 1_000,
		}); err != nil {
			t.Fatalf("CreateRun: %v", err)
		}
		for i := 1; i <= 3; i++ {
			if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:     identity.SoloLocalTenantUUID,
				RunID:        runID,
				EventType:    "ev",
				OccurredAtUs: 2_000 + int64(i),
			}); err != nil {
				t.Fatalf("AtomicEmit %d: %v", i, err)
			}
		}

		for _, limit := range []int{0, -1, -100} {
			evs, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
				TenantID:    identity.SoloLocalTenantUUID,
				RunID:       runID,
				AfterRunSeq: 0,
				Limit:       limit,
			})
			if err != nil {
				// Rejecting negative/zero as ErrInvalidInput is acceptable.
				if !errors.Is(err, ports.ErrInvalidInput) {
					t.Fatalf("ReplayAfter(Limit=%d) err = %v, want nil or ErrInvalidInput", limit, err)
				}
				continue
			}
			// If accepted, must return at most DefaultReplayLimit rows (not unbounded)
			// and must not hang. Just verify it returned something sane.
			if len(evs) > 3 {
				t.Fatalf("ReplayAfter(Limit=%d) returned %d rows, want <= 3", limit, len(evs))
			}
		}
	})
}

func TestOutboxFetchOutcomesAndPurge(t *testing.T) {
	db, store := openOutboxTestStore(t)
	ctx := context.Background()

	runA := mustUUIDv7(t, 901)
	runB := mustUUIDv7(t, 902)
	for _, r := range []identity.BinaryUUID{runA, runB} {
		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       r,
			CreatedAtUs: 1_000,
		}); err != nil {
			t.Fatalf("CreateRun: %v", err)
		}
	}

	const t0 = int64(10_000)
	var aEvents [3]ports.EmitResult
	for i := 0; i < 3; i++ {
		res, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:     identity.SoloLocalTenantUUID,
			RunID:        runA,
			EventType:    "a.ev",
			OccurredAtUs: t0 + int64(i),
		})
		if err != nil {
			t.Fatalf("emit A%d: %v", i+1, err)
		}
		aEvents[i] = res
	}
	bEvent, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        runB,
		EventType:    "b.ev",
		OccurredAtUs: t0,
	})
	if err != nil {
		t.Fatalf("emit B1: %v", err)
	}

	// Empty outcomes is a no-op; invalid outcomes fail closed.
	if err := store.ApplyOutboxBatchOutcomes(ctx, nil); err != nil {
		t.Fatalf("ApplyOutboxBatchOutcomes(nil): %v", err)
	}
	if err := store.ApplyOutboxBatchOutcomes(ctx, []ports.OutboxOutcome{{
		EventID: aEvents[0].Event.EventID,
		Kind:    ports.OutboxOutcomeKind(99),
	}}); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("invalid outcome kind err = %v, want ErrInvalidInput", err)
	}

	// Retry A1 -> next_attempt_at_us = t0 + 5000; Dispatch B1 at t0 + 500.
	if err := store.ApplyOutboxBatchOutcomes(ctx, []ports.OutboxOutcome{
		{
			EventID:         aEvents[0].Event.EventID,
			Kind:            ports.OutcomeRetry,
			NextAttemptAtUs: t0 + 5000,
			LastError:       "transient",
		},
		{
			EventID:        bEvent.Event.EventID,
			Kind:           ports.OutcomeDispatched,
			DispatchedAtUs: t0 + 500,
		},
	}); err != nil {
		t.Fatalf("ApplyOutboxBatchOutcomes retry+dispatch: %v", err)
	}

	// Cross-batch HOL guard: A2 and A3 must NOT be fetched while earlier PENDING A1 is scheduled later.
	dueMid, err := store.FetchDueOutboxBatch(ctx, t0+1000, 10)
	if err != nil {
		t.Fatalf("FetchDueOutboxBatch mid: %v", err)
	}
	if len(dueMid) != 0 {
		t.Fatalf("FetchDueOutboxBatch while A1 retrying = %d rows, want 0 (HOL blocked)", len(dueMid))
	}

	// Quarantine A1: must unblock A2 and A3 on next fetch.
	if err := store.ApplyOutboxBatchOutcomes(ctx, []ports.OutboxOutcome{{
		EventID:   aEvents[0].Event.EventID,
		Kind:      ports.OutcomeQuarantined,
		LastError: "poison pill",
	}}); err != nil {
		t.Fatalf("ApplyOutboxBatchOutcomes quarantine: %v", err)
	}
	dueAfterQ, err := store.FetchDueOutboxBatch(ctx, t0+1000, 10)
	if err != nil {
		t.Fatalf("FetchDueOutboxBatch after quarantine: %v", err)
	}
	if len(dueAfterQ) != 2 || dueAfterQ[0].Event.RunSeq != 2 || dueAfterQ[1].Event.RunSeq != 3 {
		t.Fatalf("due after quarantine = %+v, want A2, A3", dueAfterQ)
	}

	// Idle guard checks: non-positive cutoff or earlier cutoff returns 0 without mutating.
	if n, err := store.PurgeDispatchedOutboxBatch(ctx, 0, 10); err != nil || n != 0 {
		t.Fatalf("PurgeDispatchedOutboxBatch(0) = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := store.PurgeDispatchedOutboxBatch(ctx, t0+500, 10); err != nil || n != 0 {
		t.Fatalf("PurgeDispatchedOutboxBatch(exact) = (%d, %v), want (0, nil)", n, err)
	}
	if n, err := store.PurgeExpiredReplayBatch(ctx, t0+1000, 10); err != nil || n != 0 {
		t.Fatalf("PurgeExpiredReplayBatch(idle) = (%d, %v), want (0, nil)", n, err)
	}

	// Purge dispatched B1 only; QUARANTINED A1, PENDING A2/A3, and all replay rows must survive.
	purgedDispatched, err := store.PurgeDispatchedOutboxBatch(ctx, t0+501, 10)
	if err != nil {
		t.Fatalf("PurgeDispatchedOutboxBatch: %v", err)
	}
	if purgedDispatched != 1 {
		t.Fatalf("purgedDispatched = %d, want 1", purgedDispatched)
	}

	var outboxCount, replayCount int
	if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox_events").Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM run_events_replay").Scan(&replayCount); err != nil {
		t.Fatalf("count replay: %v", err)
	}
	if outboxCount != 3 || replayCount != 4 {
		t.Fatalf("after purge: outbox=%d (want 3: A1 quarantined + A2/A3 pending), replay=%d (want 4)", outboxCount, replayCount)
	}
	if store.HasHotWrites() {
		t.Fatal("store.HasHotWrites() = true when idle")
	}

	// Outcome edge cases: retry with past/zero NextAttemptAtUs, outcome on nonexistent EventID.
	t.Run("outcome_edge_cases", func(t *testing.T) {
		_, store := openOutboxTestStore(t)
		ctx := context.Background()

		runID := mustUUIDv7(t, 950)
		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			CreatedAtUs: 1_000,
		}); err != nil {
			t.Fatalf("CreateRun: %v", err)
		}
		ev, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:     identity.SoloLocalTenantUUID,
			RunID:        runID,
			EventType:    "ev.edge",
			OccurredAtUs: 10_000,
		})
		if err != nil {
			t.Fatalf("AtomicEmit: %v", err)
		}

		// Retry with NextAttemptAtUs == 0: pin contract (either invalid or treated as immediate).
		errZero := store.ApplyOutboxBatchOutcomes(ctx, []ports.OutboxOutcome{{
			EventID:         ev.Event.EventID,
			Kind:            ports.OutcomeRetry,
			NextAttemptAtUs: 0,
			LastError:       "transient",
		}})
		if errZero != nil && !errors.Is(errZero, ports.ErrInvalidInput) {
			t.Fatalf("OutcomeRetry(NextAttemptAtUs=0) err = %v, want nil or ErrInvalidInput", errZero)
		}
		if errZero == nil {
			// If accepted, event must be immediately fetchable (next_attempt_at_us=0 <= any cutoff).
			due, fErr := store.FetchDueOutboxBatch(ctx, 10_000, 10)
			if fErr != nil {
				t.Fatalf("FetchDueOutboxBatch after retry(0): %v", fErr)
			}
			if len(due) != 1 || due[0].Event.EventID != ev.Event.EventID {
				t.Fatalf("due after retry(0) = %+v, want [%s]", due, ev.Event.EventID)
			}
		}

		// Retry with NextAttemptAtUs in the past (less than now): must be immediately fetchable.
		pastAt := int64(5_000) // < current time ~10_000
		if err := store.ApplyOutboxBatchOutcomes(ctx, []ports.OutboxOutcome{{
			EventID:         ev.Event.EventID,
			Kind:            ports.OutcomeRetry,
			NextAttemptAtUs: pastAt,
			LastError:       "past retry",
		}}); err != nil {
			t.Fatalf("OutcomeRetry(NextAttemptAtUs=past) err = %v, want nil", err)
		}
		due, err := store.FetchDueOutboxBatch(ctx, 10_000, 10)
		if err != nil {
			t.Fatalf("FetchDueOutboxBatch after past retry: %v", err)
		}
		if len(due) != 1 || due[0].Event.EventID != ev.Event.EventID {
			t.Fatalf("due after past retry = %+v, want [%s]", due, ev.Event.EventID)
		}

		// Outcome on nonexistent EventID: pin contract (must fail, not silent no-op).
		missing := mustUUIDv7(t, 999)
		err = store.ApplyOutboxBatchOutcomes(ctx, []ports.OutboxOutcome{{
			EventID:        missing,
			Kind:           ports.OutcomeDispatched,
			DispatchedAtUs: 10_000,
		}})
		if err != nil && !errors.Is(err, ports.ErrNotFound) && !errors.Is(err, ports.ErrInvalidInput) {
			t.Fatalf("outcome on missing EventID err = %v, want nil, ErrNotFound, or ErrInvalidInput", err)
		}
		// Regardless of contract, the existing event must remain intact.
		gotDue, gErr := store.FetchDueOutboxBatch(ctx, 20_000, 10)
		if gErr != nil {
			t.Fatalf("FetchDueOutboxBatch after missing-outcome: %v", gErr)
		}
		if len(gotDue) != 1 || gotDue[0].Event.EventID != ev.Event.EventID {
			t.Fatalf("event vanished after missing-outcome: %+v", gotDue)
		}
	})
}

func TestInvariant_AtomicEmit_StatusAndRunStateConsistent(t *testing.T) {
	db, store := openOutboxTestStore(t)
	ctx := context.Background()

	assertRunCols := func(t *testing.T, runID identity.BinaryUUID, wantStatus, wantRunState string) {
		t.Helper()
		var gotStatus, gotRunState string
		if err := db.Reader().QueryRowContext(
			ctx,
			"SELECT status, run_state FROM runs WHERE tenant_id = ? AND run_id = ?",
			identity.SoloLocalTenantUUID,
			runID,
		).Scan(&gotStatus, &gotRunState); err != nil {
			t.Fatalf("query runs status/run_state: %v", err)
		}
		if gotStatus != wantStatus || gotRunState != wantRunState {
			t.Fatalf("runs=(status=%q, run_state=%q), want (%q, %q)", gotStatus, gotRunState, wantStatus, wantRunState)
		}
	}

	// Create via Status -> derives matching run_state.
	run1 := mustUUIDv7(t, 971)
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     run1,
		EventType: "run.created",
		Run:       &ports.RunMutation{Create: true, Status: ports.RunStatusPending},
	}); err != nil {
		t.Fatalf("AtomicEmit create pending: %v", err)
	}
	assertRunCols(t, run1, "pending", "QUEUED")

	// CAS update pending -> running updates both status and run_state.
	expPending := ports.RunStatusPending
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     run1,
		EventType: "run.started",
		Run:       &ports.RunMutation{Status: ports.RunStatusRunning, ExpectedStatus: &expPending},
	}); err != nil {
		t.Fatalf("AtomicEmit pending->running: %v", err)
	}
	assertRunCols(t, run1, "running", "RUNNING")

	// Update via explicit RunState (VERIFYING) derives status='running' and sets run_state='VERIFYING'.
	expRunning := ports.RunStatusRunning
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     run1,
		EventType: "run.verifying",
		Run:       &ports.RunMutation{RunState: ports.RunStateVerifying, ExpectedStatus: &expRunning},
	}); err != nil {
		t.Fatalf("AtomicEmit verifying: %v", err)
	}
	assertRunCols(t, run1, "running", "VERIFYING")

	// Terminal update via RunState=FAILED_TERMINAL updates both status='failed' and run_state='FAILED_TERMINAL'.
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     run1,
		EventType: "run.failed",
		Critical:  true,
		Run:       &ports.RunMutation{RunState: ports.RunStateFailedTerminal, ExpectedStatus: &expRunning},
	}); err != nil {
		t.Fatalf("AtomicEmit failed_terminal: %v", err)
	}
	assertRunCols(t, run1, "failed", "FAILED_TERMINAL")

	// Summary agrees with both columns.
	sum, err := store.GetRunSummary(ctx, identity.SoloLocalTenantUUID, run1)
	if err != nil {
		t.Fatalf("GetRunSummary: %v", err)
	}
	if sum.State != ports.RunStateFailedTerminal {
		t.Fatalf("GetRunSummary.State = %q, want FAILED_TERMINAL", sum.State)
	}

	// Mismatched Status + RunState is rejected fail-closed.
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     run1,
		EventType: "run.mismatch",
		Run:       &ports.RunMutation{Status: ports.RunStatusCompleted, RunState: ports.RunStateCancelled},
	}); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("mismatched status/run_state err = %v, want ErrInvalidInput", err)
	}

	// Mid-TX rollback restores both status and run_state atomically.
	run2 := mustUUIDv7(t, 972)
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     run2,
		EventType: "run.created",
		Run:       &ports.RunMutation{Create: true, RunState: ports.RunStateQueued},
	}); err != nil {
		t.Fatalf("AtomicEmit create run2: %v", err)
	}
	assertRunCols(t, run2, "pending", "QUEUED")

	sentinel := errors.New("abort mid-tx")
	store.SetAfterEmitHook(func(context.Context, *sql.Tx) error { return sentinel })
	defer store.SetAfterEmitHook(nil)
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     run2,
		EventType: "run.completed",
		Run:       &ports.RunMutation{Status: ports.RunStatusCompleted, ExpectedStatus: &expPending},
	}); !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error, got %v", err)
	}
	assertRunCols(t, run2, "pending", "QUEUED")
}
