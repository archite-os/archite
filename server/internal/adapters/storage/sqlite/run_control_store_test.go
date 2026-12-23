package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestRunControlStore_CreateGetLegacyFallbackAndBackpressure(t *testing.T) {
	db, store := openOutboxTestStore(t, sqlite.WithDefaultMaxOutboxPending(2))
	ctx := context.Background()

	var wakeups atomic.Int32
	store.SetOutboxWakeup(func() {
		wakeups.Add(1)
	})

	runID := mustUUIDv7(t, 501)
	evID := mustUUIDv7(t, 502)
	ts := int64(1_700_000_000_000_000)

	summary, err := store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID,
		EventID:          evID,
		ScopeID:          "repo/core",
		Objective:        "implement run control",
		EffectiveTier:    ports.ExecutionTierUnspecified, // resolves to STANDARD
		OccurredAtUs:     ts,
		ReplayRetention:  ports.MinReplayRetention,
		ServerEventBytes: []byte("ser-1"),
	})
	if err != nil {
		t.Fatalf("CreateRunSummary: %v", err)
	}
	if summary.State != ports.RunStateQueued ||
		summary.EffectiveTier != ports.ExecutionTierStandard ||
		summary.NextRunSeq != 2 ||
		summary.MinRetainedRunSeq != 1 ||
		summary.ScopeID != "repo/core" ||
		summary.Objective != "implement run control" {
		t.Fatalf("unexpected CreateRunSummary summary: %+v", summary)
	}
	if wakeups.Load() != 1 {
		t.Fatalf("wakeups = %d, want 1", wakeups.Load())
	}

	got, err := store.GetRunSummary(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("GetRunSummary: %v", err)
	}
	if got != summary {
		t.Fatalf("GetRunSummary = %+v, want %+v", got, summary)
	}

	bounds, err := store.GetRunReplayBounds(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("GetRunReplayBounds: %v", err)
	}
	if bounds.NextRunSeq != 2 || bounds.MinRetainedRunSeq != 1 {
		t.Fatalf("bounds = %+v, want {2, 1}", bounds)
	}

	// Cross-tenant isolation.
	if _, err := store.GetRunSummary(ctx, identity.PlatformTenantUUID, runID); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("cross-tenant GetRunSummary err = %v, want ErrNotFound", err)
	}
	if _, err := store.GetRunReplayBounds(ctx, identity.PlatformTenantUUID, runID); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("cross-tenant GetRunReplayBounds err = %v, want ErrNotFound", err)
	}

	// Outbox & replay row persisted at run_seq=1.
	due, err := store.FetchDueOutboxBatch(ctx, ts, 10)
	if err != nil || len(due) != 1 {
		t.Fatalf("FetchDueOutboxBatch = (%d, %v), want 1", len(due), err)
	}
	if due[0].Event.RunSeq != 1 || due[0].Event.EventType != "run.state_changed" || string(due[0].Event.Payload) != "ser-1" {
		t.Fatalf("outbox event = %+v", due[0].Event)
	}
	replayed, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		AfterRunSeq: 0,
		Limit:       10,
	})
	if err != nil || len(replayed) != 1 || string(replayed[0].Payload) != "ser-1" {
		t.Fatalf("ReplayAfter = (%+v, %v)", replayed, err)
	}

	// Legacy rows with run_state == '' fall back deterministically from runs.status.
	legacyCases := []struct {
		status ports.RunStatus
		want   ports.RunState
		seq    int64
	}{
		{status: ports.RunStatusPending, want: ports.RunStateQueued, seq: 1},
		{status: ports.RunStatusRunning, want: ports.RunStateRunning, seq: 4},
		{status: ports.RunStatusCompleted, want: ports.RunStateCompleted, seq: 7},
		{status: ports.RunStatusFailed, want: ports.RunStateFailedTerminal, seq: 9},
		{status: ports.RunStatusCancelled, want: ports.RunStateCancelled, seq: 11},
	}
	for i, tc := range legacyCases {
		legID := mustUUIDv7(t, uint64(520+i))
		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       legID,
			Status:      tc.status,
			NextRunSeq:  tc.seq,
			CreatedAtUs: ts + int64(i+1),
		}); err != nil {
			t.Fatalf("CreateRun legacy %s: %v", tc.status, err)
		}
		legSummary, err := store.GetRunSummary(ctx, identity.SoloLocalTenantUUID, legID)
		if err != nil {
			t.Fatalf("GetRunSummary legacy %s: %v", tc.status, err)
		}
		if legSummary.State != tc.want || legSummary.NextRunSeq != tc.seq {
			t.Fatalf("legacy %s summary = %+v, want state=%s next_run_seq=%d", tc.status, legSummary, tc.want, tc.seq)
		}
	}

	// Backpressure: create 2nd run succeeds (pending=2), 3rd fails atomically with ErrOutboxBackpressure.
	runID2 := mustUUIDv7(t, 550)
	if _, err := store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID2,
		ScopeID:          "repo/core",
		Objective:        "second run",
		EffectiveTier:    ports.ExecutionTierStandard,
		OccurredAtUs:     ts + 10,
		ServerEventBytes: []byte("ser-2"),
	}); err != nil {
		t.Fatalf("CreateRunSummary #2: %v", err)
	}

	runID3 := mustUUIDv7(t, 551)
	if _, err := store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID3,
		ScopeID:          "repo/core",
		Objective:        "third run",
		EffectiveTier:    ports.ExecutionTierStandard,
		OccurredAtUs:     ts + 20,
		ServerEventBytes: []byte("ser-3"),
	}); !errors.Is(err, ports.ErrOutboxBackpressure) {
		t.Fatalf("CreateRunSummary #3 err = %v, want ErrOutboxBackpressure", err)
	}
	if _, err := store.GetRunSummary(ctx, identity.SoloLocalTenantUUID, runID3); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("backpressure-rejected run should not exist, err = %v", err)
	}

	// Mid-TX rollback via ExecuteIdempotent leaves zero run/outbox/replay rows and does not trigger wakeup.
	prevWakeups := wakeups.Load()
	runIDRoll := mustUUIDv7(t, 552)
	sentinel := errors.New("abort tx")
	opID, err := identity.DeriveSoloOperatorID("1000")
	if err != nil {
		t.Fatalf("DeriveSoloOperatorID: %v", err)
	}
	_, err = store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
		Key: ports.IdempotencyKey{
			TenantID:       identity.SoloLocalTenantUUID,
			OperatorID:     opID,
			RPCMethod:      "/archite.v1.ArchiteuthisService/StartRun",
			IdempotencyKey: "k-rb",
		},
		RequestJCSSHA256: fmt.Sprintf("%064d", 1),
		NowUs:            ts,
	}, func(txCtx context.Context) ([]byte, func(), error) {
		if _, err := store.CreateRunSummary(txCtx, ports.CreateRunSummaryParams{
			TenantID:         identity.SoloLocalTenantUUID,
			RunID:            runIDRoll,
			ScopeID:          "repo/core",
			Objective:        "rollback",
			EffectiveTier:    ports.ExecutionTierStandard,
			MaxOutboxPending: 10,
			OccurredAtUs:     ts + 30,
			ServerEventBytes: []byte("ser-rb"),
		}); err != nil {
			return nil, nil, err
		}
		return []byte("ok"), store.NotifyOutbox, sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("ExecuteIdempotent rollback err = %v, want sentinel", err)
	}
	if wakeups.Load() != prevWakeups {
		t.Fatalf("wakeup fired on rolled-back tx: got %d want %d", wakeups.Load(), prevWakeups)
	}
	if _, err := store.GetRunSummary(ctx, identity.SoloLocalTenantUUID, runIDRoll); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("rolled-back run still exists: err = %v", err)
	}
	var rollOutbox, rollReplay int
	if err := db.Reader().QueryRowContext(ctx,
		"SELECT COUNT(*) FROM outbox_events WHERE run_id = ?", runIDRoll,
	).Scan(&rollOutbox); err != nil {
		t.Fatalf("count rollback outbox: %v", err)
	}
	if err := db.Reader().QueryRowContext(ctx,
		"SELECT COUNT(*) FROM run_events_replay WHERE run_id = ?", runIDRoll,
	).Scan(&rollReplay); err != nil {
		t.Fatalf("count rollback replay: %v", err)
	}
	if rollOutbox != 0 || rollReplay != 0 {
		t.Fatalf("rolled-back run left outbox=%d replay=%d, want 0, 0", rollOutbox, rollReplay)
	}
}

func TestRunControlStore_ListRunsSummaryFiltersAndKeysetPagination(t *testing.T) {
	db, store := openOutboxTestStore(t)
	ctx := context.Background()

	baseTs := int64(1_700_000_000_000_000)

	// Seed 5 runs in SoloLocalTenantUUID (including a same-timestamp tie and a legacy run) + 1 in PlatformTenantUUID.
	idA := mustUUIDv7(t, 601)
	idB := mustUUIDv7(t, 602)
	idC := mustUUIDv7(t, 603)
	idD := mustUUIDv7(t, 604)
	idLeg := mustUUIDv7(t, 605)
	idForeign := mustUUIDv7(t, 606)

	for _, tc := range []struct {
		tenant identity.TenantID
		id     identity.BinaryUUID
		scope  string
		ts     int64
	}{
		{identity.SoloLocalTenantUUID, idA, "repo/alpha", baseTs + 100},
		{identity.SoloLocalTenantUUID, idB, "repo/alpha", baseTs + 200},
		{identity.SoloLocalTenantUUID, idC, "repo/beta", baseTs + 200}, // same ts as idB -> tie-break by run_id DESC
		{identity.SoloLocalTenantUUID, idD, "repo/beta", baseTs + 300},
		{identity.PlatformTenantUUID, idForeign, "repo/alpha", baseTs + 400},
	} {
		if _, err := store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
			TenantID:         tc.tenant,
			RunID:            tc.id,
			ScopeID:          tc.scope,
			Objective:        "obj",
			EffectiveTier:    ports.ExecutionTierStandard,
			OccurredAtUs:     tc.ts,
			ServerEventBytes: []byte("ev"),
		}); err != nil {
			t.Fatalf("CreateRunSummary %s: %v", tc.id, err)
		}
	}

	// Legacy run with run_state='' and status='running' under repo/alpha via direct update on scope_id.
	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       idLeg,
		Status:      ports.RunStatusRunning,
		NextRunSeq:  3,
		CreatedAtUs: baseTs + 250,
	}); err != nil {
		t.Fatalf("CreateRun legacy: %v", err)
	}
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "UPDATE runs SET scope_id = 'repo/alpha' WHERE run_id = ?", idLeg)
		return err
	}); err != nil {
		t.Fatalf("update legacy scope_id: %v", err)
	}

	// Cancel idA so states filter sees QUEUED, RUNNING, CANCELLED.
	if _, err := store.CancelRun(ctx, ports.CancelRunParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        idA,
		OccurredAtUs: baseTs + 500,
		BuildEvent: func(runSeq int64, prevState ports.RunState) (identity.BinaryUUID, []byte, error) {
			return mustUUIDv7(t, 699), []byte("cancel-a"), nil
		},
	}); err != nil {
		t.Fatalf("CancelRun(idA): %v", err)
	}

	// Keyset pagination (limit=2) returns all 5 SoloLocal runs in strict (created_at_us DESC, run_id DESC) order.
	var collected []identity.BinaryUUID
	var cursor *ports.RunCursor
	for {
		page, err := store.ListRunsSummary(ctx, ports.ListRunsSummaryFilter{
			TenantID: identity.SoloLocalTenantUUID,
			Cursor:   cursor,
			Limit:    2,
		})
		if err != nil {
			t.Fatalf("ListRunsSummary page: %v", err)
		}
		for _, r := range page.Runs {
			if r.TenantID != identity.SoloLocalTenantUUID {
				t.Fatalf("foreign tenant leaked: %s", r.TenantID)
			}
			collected = append(collected, r.RunID)
		}
		if page.NextCursor == nil {
			break
		}
		cursor = page.NextCursor
	}
	if len(collected) != 5 {
		t.Fatalf("collected %d runs, want 5", len(collected))
	}
	// idD (300), idLeg (250), max(idB,idC) (200), min(idB,idC) (200), idA (100)
	high200, low200 := idB, idC
	if string(idC[:]) > string(idB[:]) {
		high200, low200 = idC, idB
	}
	wantOrder := []identity.BinaryUUID{idD, idLeg, high200, low200, idA}
	for i, w := range wantOrder {
		if collected[i] != w {
			t.Fatalf("order[%d] = %s, want %s (full=%v)", i, collected[i], w, collected)
		}
	}

	// Filter by scope_id + states (including legacy RUNNING fallback).
	pageFiltered, err := store.ListRunsSummary(ctx, ports.ListRunsSummaryFilter{
		TenantID: identity.SoloLocalTenantUUID,
		ScopeID:  "repo/alpha",
		States:   []ports.RunState{ports.RunStateRunning, ports.RunStateCancelled},
	})
	if err != nil {
		t.Fatalf("ListRunsSummary filtered: %v", err)
	}
	if len(pageFiltered.Runs) != 2 || pageFiltered.Runs[0].RunID != idLeg || pageFiltered.Runs[1].RunID != idA {
		t.Fatalf("filtered runs = %+v, want [idLeg, idA]", pageFiltered.Runs)
	}

	// Filter by tier=STANDARD vs invalid tier.
	std := ports.ExecutionTierStandard
	tierPage, err := store.ListRunsSummary(ctx, ports.ListRunsSummaryFilter{
		TenantID: identity.SoloLocalTenantUUID,
		Tier:     &std,
	})
	if err != nil || len(tierPage.Runs) != 5 {
		t.Fatalf("tier=STANDARD = (%d, %v), want 5", len(tierPage.Runs), err)
	}

	unspec := ports.ExecutionTierUnspecified
	if _, err := store.ListRunsSummary(ctx, ports.ListRunsSummaryFilter{
		TenantID: identity.SoloLocalTenantUUID,
		Tier:     &unspec,
	}); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("tier=UNSPECIFIED err = %v, want ErrInvalidInput", err)
	}

	if _, err := store.ListRunsSummary(ctx, ports.ListRunsSummaryFilter{
		TenantID: identity.SoloLocalTenantUUID,
		States:   []ports.RunState{""},
	}); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("blank state filter err = %v, want ErrInvalidInput", err)
	}
}

func TestRunControlStore_CancelRunTransitionsAndTerminalPolicy(t *testing.T) {
	db, store := openOutboxTestStore(t, sqlite.WithDefaultMaxOutboxPending(1))
	ctx := context.Background()

	ts := int64(1_700_000_000_000_000)
	runID := mustUUIDv7(t, 701)

	if _, err := store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID,
		ScopeID:          "repo/main",
		Objective:        "cancel test",
		EffectiveTier:    ports.ExecutionTierStandard,
		OccurredAtUs:     ts,
		ServerEventBytes: []byte("queued"),
	}); err != nil {
		t.Fatalf("CreateRunSummary: %v", err)
	}

	// Even with pending=1 == MaxOutboxPending=1, CancelRun succeeds (Critical=true bypasses backpressure).
	res1, err := store.CancelRun(ctx, ports.CancelRunParams{
		TenantID:        identity.SoloLocalTenantUUID,
		RunID:           runID,
		Reason:          "user aborted",
		OccurredAtUs:    ts + 100,
		ReplayRetention: ports.MinReplayRetention,
		BuildEvent: func(runSeq int64, prevState ports.RunState) (identity.BinaryUUID, []byte, error) {
			if runSeq != 2 || prevState != ports.RunStateQueued {
				return identity.BinaryUUID{}, nil, fmt.Errorf("unexpected (%d, %s)", runSeq, prevState)
			}
			return mustUUIDv7(t, 702), []byte("cancelled-seq-2"), nil
		},
	})
	if err != nil {
		t.Fatalf("CancelRun: %v", err)
	}
	if res1.State != ports.RunStateCancelled || res1.SettledAtRunSeq != 2 || !res1.EventEmitted {
		t.Fatalf("res1 = %+v, want {CANCELLED, 2, true}", res1)
	}

	// Re-cancelling CANCELLED run is idempotent with EventEmitted=false and zero BuildEvent calls.
	buildCalls := 0
	res2, err := store.CancelRun(ctx, ports.CancelRunParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        runID,
		OccurredAtUs: ts + 200,
		BuildEvent: func(int64, ports.RunState) (identity.BinaryUUID, []byte, error) {
			buildCalls++
			return identity.BinaryUUID{}, nil, nil
		},
	})
	if err != nil {
		t.Fatalf("idempotent CancelRun: %v", err)
	}
	if res2.State != ports.RunStateCancelled || res2.SettledAtRunSeq != 2 || res2.EventEmitted || buildCalls != 0 {
		t.Fatalf("res2 = %+v buildCalls=%d, want {CANCELLED, 2, false} buildCalls=0", res2, buildCalls)
	}

	replayed, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		AfterRunSeq: 0,
		Limit:       10,
	})
	if err != nil || len(replayed) != 2 {
		t.Fatalf("ReplayAfter len = %d err = %v, want 2", len(replayed), err)
	}
	var outboxCount int
	if err := db.Reader().QueryRowContext(ctx,
		"SELECT COUNT(*) FROM outbox_events WHERE run_id = ?", runID,
	).Scan(&outboxCount); err != nil {
		t.Fatalf("count outbox after idempotent re-cancel: %v", err)
	}
	if outboxCount != 2 {
		t.Fatalf("outbox count after idempotent re-cancel = %d, want 2 (no extra row from re-cancel)", outboxCount)
	}

	// COMPLETED and FAILED_TERMINAL runs reject CancelRun with ErrRunTerminalNotCancel and zero DB mutation.
	for i, tc := range []struct {
		name     string
		status   ports.RunStatus
		runState string
	}{
		{name: "state_completed", status: ports.RunStatusCompleted, runState: "COMPLETED"},
		{name: "state_failed_terminal", status: ports.RunStatusFailed, runState: "FAILED_TERMINAL"},
		{name: "legacy_completed", status: ports.RunStatusCompleted, runState: ""},
		{name: "legacy_failed", status: ports.RunStatusFailed, runState: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			termID := mustUUIDv7(t, uint64(720+i))
			if _, err := store.CreateRun(ctx, ports.CreateRunParams{
				TenantID:    identity.SoloLocalTenantUUID,
				RunID:       termID,
				Status:      tc.status,
				NextRunSeq:  5,
				CreatedAtUs: ts,
			}); err != nil {
				t.Fatalf("CreateRun: %v", err)
			}
			if tc.runState != "" {
				if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
					_, err := tx.ExecContext(ctx, "UPDATE runs SET run_state = ? WHERE run_id = ?", tc.runState, termID)
					return err
				}); err != nil {
					t.Fatalf("set run_state: %v", err)
				}
			}

			_, err := store.CancelRun(ctx, ports.CancelRunParams{
				TenantID:     identity.SoloLocalTenantUUID,
				RunID:        termID,
				OccurredAtUs: ts + 50,
			})
			if !errors.Is(err, ports.ErrRunTerminalNotCancel) {
				t.Fatalf("CancelRun(%s) err = %v, want ErrRunTerminalNotCancel", tc.name, err)
			}

			bounds, bErr := store.GetRunReplayBounds(ctx, identity.SoloLocalTenantUUID, termID)
			if bErr != nil || bounds.NextRunSeq != 5 {
				t.Fatalf("bounds after rejected cancel = (%+v, %v), want NextRunSeq=5", bounds, bErr)
			}
		})
	}

	// Cross-tenant CancelRun returns ErrNotFound.
	if _, err := store.CancelRun(ctx, ports.CancelRunParams{
		TenantID:     identity.PlatformTenantUUID,
		RunID:        runID,
		OccurredAtUs: ts + 300,
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("cross-tenant CancelRun err = %v, want ErrNotFound", err)
	}
	finalSummary, err := store.GetRunSummary(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("GetRunSummary after cross-tenant cancel: %v", err)
	}
	if finalSummary.State != ports.RunStateCancelled || finalSummary.NextRunSeq != 3 {
		t.Fatalf("cross-tenant CancelRun mutated run: state=%s next_run_seq=%d, want CANCELLED/3",
			finalSummary.State, finalSummary.NextRunSeq)
	}

	// Verify non-terminal legacy running run transitions cleanly from RUNNING -> CANCELLED.
	legRunningID := mustUUIDv7(t, 750)
	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       legRunningID,
		Status:      ports.RunStatusRunning,
		NextRunSeq:  3,
		CreatedAtUs: ts,
	}); err != nil {
		t.Fatalf("CreateRun legacy running: %v", err)
	}
	resLeg, err := store.CancelRun(ctx, ports.CancelRunParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        legRunningID,
		Reason:       "legacy stop",
		OccurredAtUs: ts + 400,
		BuildEvent: func(runSeq int64, prevState ports.RunState) (identity.BinaryUUID, []byte, error) {
			if runSeq != 3 || prevState != ports.RunStateRunning {
				return identity.BinaryUUID{}, nil, fmt.Errorf("unexpected (%d, %s)", runSeq, prevState)
			}
			return mustUUIDv7(t, 751), []byte("legacy-cancel"), nil
		},
	})
	if err != nil || resLeg.SettledAtRunSeq != 3 || !resLeg.EventEmitted {
		t.Fatalf("CancelRun legacy running = (%+v, %v)", resLeg, err)
	}
}
