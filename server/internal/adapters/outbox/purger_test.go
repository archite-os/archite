package outbox_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/archite-os/archite/server/internal/adapters/outbox"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

type stubPurgeStore struct {
	mu                   sync.Mutex
	hotWrites            atomic.Bool
	hotChecks            atomic.Int64
	replayCalls          int
	outboxCalls          int
	idempotencyCalls     int
	replayRemain         int64
	outboxRemain         int64
	idempotencyRemain    int64
	lastReplayLimit      int
	lastOutboxLimit      int
	lastOutboxCutoff     int64
	lastIdempotencyLimit int
	lastIdempotencyNowUs int64
	onPurgeReplayHook    func(call int)
	replayErr            error
	outboxErr            error
	idempotencyErr       error
}

func (s *stubPurgeStore) PurgeExpiredReplayBatch(_ context.Context, _ int64, limit int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replayCalls++
	s.lastReplayLimit = limit
	if s.replayErr != nil {
		return 0, s.replayErr
	}
	if s.onPurgeReplayHook != nil {
		s.onPurgeReplayHook(s.replayCalls)
	}
	n := min(s.replayRemain, int64(limit))
	s.replayRemain -= n
	return n, nil
}

func (s *stubPurgeStore) PurgeDispatchedOutboxBatch(_ context.Context, cutoffUs int64, limit int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.outboxCalls++
	s.lastOutboxLimit = limit
	s.lastOutboxCutoff = cutoffUs
	if s.outboxErr != nil {
		return 0, s.outboxErr
	}
	n := min(s.outboxRemain, int64(limit))
	s.outboxRemain -= n
	return n, nil
}

func (s *stubPurgeStore) PurgeExpiredIdempotencyBatch(_ context.Context, nowUs int64, limit int) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.idempotencyCalls++
	s.lastIdempotencyLimit = limit
	s.lastIdempotencyNowUs = nowUs
	if s.idempotencyErr != nil {
		return 0, s.idempotencyErr
	}
	n := min(s.idempotencyRemain, int64(limit))
	s.idempotencyRemain -= n
	return n, nil
}

func (s *stubPurgeStore) HasHotWrites() bool {
	s.hotChecks.Add(1)
	return s.hotWrites.Load()
}

func TestInvariant_ST03_ReplaySurvivesOutboxPurge(t *testing.T) {
	t.Run("outbox_dispatched_purged_while_replay_pending_and_quarantined_survive", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "data", "core.db")
		db, store := openMigratedStore(t, dbPath)
		defer func() {
			if err := db.Close(); err != nil {
				t.Errorf("db.Close(): %v", err)
			}
		}()

		ctx := context.Background()
		t0 := time.Unix(1_700_000_000, 0).UTC()
		runID := mustUUIDv7At(t, t0)

		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			CreatedAtUs: t0.UnixMicro(),
		}); err != nil {
			t.Fatalf("CreateRun: %v", err)
		}

		// Emit 6 events at t0: seq 1..3 DISPATCHED, seq 4 QUARANTINED, seq 5..6 PENDING.
		var emitted [6]ports.EmitResult
		for i := 0; i < 6; i++ {
			retention := ports.MinReplayRetention
			if i >= 4 {
				retention = 10 * time.Minute
			}
			res, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:        identity.SoloLocalTenantUUID,
				RunID:           runID,
				EventType:       "ev.step",
				Payload:         []byte{byte(i + 1)},
				OccurredAtUs:    t0.UnixMicro() + int64(i),
				ReplayRetention: retention,
			})
			if err != nil {
				t.Fatalf("AtomicEmit %d: %v", i+1, err)
			}
			emitted[i] = res
		}

		// Dispatch 1..3 at t0+10s and quarantine 4 (permanent poison pill); 5..6 remain PENDING.
		dispatchAt := t0.Add(10 * time.Second).UnixMicro()
		if err := store.ApplyOutboxBatchOutcomes(ctx, []ports.OutboxOutcome{
			{EventID: emitted[0].Event.EventID, Kind: ports.OutcomeDispatched, DispatchedAtUs: dispatchAt},
			{EventID: emitted[1].Event.EventID, Kind: ports.OutcomeDispatched, DispatchedAtUs: dispatchAt + 1},
			{EventID: emitted[2].Event.EventID, Kind: ports.OutcomeDispatched, DispatchedAtUs: dispatchAt + 2},
			{EventID: emitted[3].Event.EventID, Kind: ports.OutcomeQuarantined, LastError: "poison"},
		}); err != nil {
			t.Fatalf("ApplyOutboxBatchOutcomes: %v", err)
		}

		now := t0.Add(2 * time.Minute) // > dispatchAt + 1m, well within >= 5m replay retention
		purger := outbox.NewPurger(store, outbox.PurgerConfig{
			OutboxDispatchedRetention: 1 * time.Minute,
			BatchSize:                 2,
			MaxBatchesPerTick:         10,
			Now:                       func() time.Time { return now },
		}, discardLogger())

		stats, err := purger.PurgeOnce(ctx)
		if err != nil {
			t.Fatalf("PurgeOnce at +2m: %v", err)
		}
		if stats.OutboxDeleted != 3 || stats.ReplayDeleted != 0 || stats.Batches != 2 {
			t.Fatalf("stats at +2m = %+v, want OutboxDeleted=3 ReplayDeleted=0 Batches=2", stats)
		}

		// PENDING (2) and QUARANTINED (1) outbox rows must NEVER be purged.
		var outboxRemaining int
		if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox_events").Scan(&outboxRemaining); err != nil {
			t.Fatalf("count outbox_events: %v", err)
		}
		if outboxRemaining != 3 {
			t.Fatalf("outbox_events remaining = %d, want 3 (1 quarantined + 2 pending)", outboxRemaining)
		}

		// All 6 replay rows must survive within 5m retention and remain readable via ReplayAfter.
		replayEvents, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			AfterRunSeq: 0,
			Limit:       10,
		})
		if err != nil || len(replayEvents) != 6 {
			t.Fatalf("ReplayAfter at +2m = (%d events, %v), want 6", len(replayEvents), err)
		}

		// Advance past 5m replay retention (to +6m): seq 1..4 expire (BatchSize=2 -> 2 batches + 1 final check batch).
		now = t0.Add(6 * time.Minute)
		stats2, err := purger.PurgeOnce(ctx)
		if err != nil {
			t.Fatalf("PurgeOnce at +6m: %v", err)
		}
		if stats2.ReplayDeleted != 4 || stats2.OutboxDeleted != 0 || stats2.Batches != 3 {
			t.Fatalf("stats at +6m = %+v, want ReplayDeleted=4 OutboxDeleted=0 Batches=3", stats2)
		}

		// min_retained_run_seq must have advanced to 5; after < 4 returns ErrResyncRequired.
		for _, after := range []int64{0, 1, 2, 3} {
			if _, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
				TenantID:    identity.SoloLocalTenantUUID,
				RunID:       runID,
				AfterRunSeq: after,
			}); !errors.Is(err, ports.ErrResyncRequired) {
				t.Fatalf("ReplayAfter(after=%d) err = %v, want ErrResyncRequired", after, err)
			}
		}
		retained, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			AfterRunSeq: 4,
		})
		if err != nil || len(retained) != 2 || retained[0].RunSeq != 5 || retained[1].RunSeq != 6 {
			t.Fatalf("ReplayAfter(after=4) = (%+v, %v), want seqs [5,6]", retained, err)
		}

		// PENDING and QUARANTINED outbox rows STILL survive even after replay rows expired.
		if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox_events").Scan(&outboxRemaining); err != nil {
			t.Fatalf("count outbox_events after replay purge: %v", err)
		}
		if outboxRemaining != 3 {
			t.Fatalf("outbox_events remaining after replay purge = %d, want 3", outboxRemaining)
		}

		// Advance past 10m retention: remaining replay rows 5..6 purge; min_retained_run_seq advances to 7.
		now = t0.Add(11 * time.Minute)
		stats3, err := purger.PurgeOnce(ctx)
		if err != nil {
			t.Fatalf("PurgeOnce at +11m: %v", err)
		}
		if stats3.ReplayDeleted != 2 {
			t.Fatalf("stats at +11m ReplayDeleted = %d, want 2", stats3.ReplayDeleted)
		}
		if _, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			AfterRunSeq: 5,
		}); !errors.Is(err, ports.ErrResyncRequired) {
			t.Fatalf("ReplayAfter(after=5) after full purge err = %v, want ErrResyncRequired", err)
		}
	})

	t.Run("yields_on_hot_writes_and_respects_microbatch_caps", func(t *testing.T) {
		now := time.Unix(1_700_000_000, 0).UTC()
		stub := &stubPurgeStore{
			replayRemain: 7,
			outboxRemain: 3,
		}
		stub.hotWrites.Store(true)
		stub.onPurgeReplayHook = func(call int) {
			if call >= 1 {
				stub.hotWrites.Store(false)
			}
		}

		purger := outbox.NewPurger(stub, outbox.PurgerConfig{
			BatchSize:         2,
			MaxBatchesPerTick: 2,
			Now:               func() time.Time { return now },
		}, discardLogger())

		start := time.Now()
		stats, err := purger.PurgeOnce(context.Background())
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("PurgeOnce: %v", err)
		}
		if elapsed < 1500*time.Microsecond {
			t.Fatalf("expected hot-write yield >= ~2ms, elapsed = %v", elapsed)
		}
		if stub.hotChecks.Load() != 2 {
			t.Fatalf("HasHotWrites checks = %d, want 2", stub.hotChecks.Load())
		}
		if stats.Batches != 2 || stats.ReplayDeleted != 4 || stats.OutboxDeleted != 3 {
			t.Fatalf("capped stats = %+v, want Batches=2 ReplayDeleted=4 OutboxDeleted=3", stats)
		}

		// Yielding while ctx is cancelled returns partial stats with nil error.
		stub.hotWrites.Store(true)
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(time.Millisecond)
			cancel()
		}()
		if _, err := purger.PurgeOnce(ctx); err != nil {
			t.Fatalf("PurgeOnce cancelled during hot yield err = %v, want nil", err)
		}
	})

	t.Run("config_clamping_and_run_ticker_lifecycle", func(t *testing.T) {
		stub := &stubPurgeStore{
			replayRemain: 1,
		}
		purger := outbox.NewPurger(stub, outbox.PurgerConfig{
			Interval:          10 * time.Millisecond,
			BatchSize:         999,
			MaxBatchesPerTick: 999,
		}, discardLogger())

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- purger.Run(ctx)
		}()

		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			stub.mu.Lock()
			calls := stub.replayCalls
			limit := stub.lastReplayLimit
			stub.mu.Unlock()
			if calls > 0 {
				if limit != 500 {
					cancel()
					t.Fatalf("clamped BatchSize = %d, want 500", limit)
				}
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Purger.Run: %v", err)
		}

		if err := (*outbox.Purger)(nil).Run(context.Background()); err == nil {
			t.Fatal("expected error for nil purger")
		}
		if _, err := (*outbox.Purger)(nil).PurgeOnce(context.Background()); err == nil {
			t.Fatal("expected error for nil purger PurgeOnce")
		}
	})

	t.Run("replay_store_error_propagates", func(t *testing.T) {
		sentinel := errors.New("replay store boom")
		stub := &stubPurgeStore{
			replayRemain: 10,
			outboxRemain: 10,
			replayErr:    sentinel,
		}
		purger := outbox.NewPurger(stub, outbox.PurgerConfig{
			BatchSize:         2,
			MaxBatchesPerTick: 5,
			Now:               func() time.Time { return time.Unix(1_700_000_000, 0).UTC() },
		}, discardLogger())

		stats, err := purger.PurgeOnce(context.Background())
		if !errors.Is(err, sentinel) {
			t.Fatalf("PurgeOnce err = %v, want %v", err, sentinel)
		}
		if stats.ReplayDeleted != 0 {
			t.Fatalf("stats.ReplayDeleted = %d, want 0 on replay error", stats.ReplayDeleted)
		}
	})

	t.Run("outbox_store_error_propagates", func(t *testing.T) {
		sentinel := errors.New("outbox store boom")
		stub := &stubPurgeStore{
			outboxRemain: 10,
			outboxErr:    sentinel,
		}
		purger := outbox.NewPurger(stub, outbox.PurgerConfig{
			BatchSize:         2,
			MaxBatchesPerTick: 5,
			Now:               func() time.Time { return time.Unix(1_700_000_000, 0).UTC() },
		}, discardLogger())

		_, err := purger.PurgeOnce(context.Background())
		if !errors.Is(err, sentinel) {
			t.Fatalf("PurgeOnce err = %v, want %v", err, sentinel)
		}
	})

	t.Run("outbox_cutoff_is_now_minus_retention", func(t *testing.T) {
		now := time.Unix(1_700_000_000, 0).UTC()
		retention := 3 * time.Minute
		stub := &stubPurgeStore{
			outboxRemain: 10,
		}
		purger := outbox.NewPurger(stub, outbox.PurgerConfig{
			OutboxDispatchedRetention: retention,
			BatchSize:                 2,
			MaxBatchesPerTick:         1,
			Now:                       func() time.Time { return now },
		}, discardLogger())

		if _, err := purger.PurgeOnce(context.Background()); err != nil {
			t.Fatalf("PurgeOnce: %v", err)
		}
		wantCutoff := now.Add(-retention).UnixMicro()
		stub.mu.Lock()
		got := stub.lastOutboxCutoff
		stub.mu.Unlock()
		if got != wantCutoff {
			t.Fatalf("outbox cutoff = %d, want %d", got, wantCutoff)
		}
	})

	t.Run("early_break_when_both_batches_below_batch_size", func(t *testing.T) {
		stub := &stubPurgeStore{
			replayRemain: 3,
			outboxRemain: 3,
		}
		purger := outbox.NewPurger(stub, outbox.PurgerConfig{
			BatchSize:         4,
			MaxBatchesPerTick: 100,
			Now:               func() time.Time { return time.Unix(1_700_000_000, 0).UTC() },
		}, discardLogger())

		stats, err := purger.PurgeOnce(context.Background())
		if err != nil {
			t.Fatalf("PurgeOnce: %v", err)
		}
		if stats.Batches != 1 {
			t.Fatalf("Batches = %d, want 1 (early break after single iteration)", stats.Batches)
		}
		stub.mu.Lock()
		replayCalls, outboxCalls := stub.replayCalls, stub.outboxCalls
		stub.mu.Unlock()
		if replayCalls != 1 || outboxCalls != 1 {
			t.Fatalf("calls = (replay=%d, outbox=%d), want (1, 1)", replayCalls, outboxCalls)
		}
	})

	t.Run("nil_ctx_and_nil_store_guards", func(t *testing.T) {
		stub := &stubPurgeStore{}
		purger := outbox.NewPurger(stub, outbox.PurgerConfig{
			BatchSize:         2,
			MaxBatchesPerTick: 1,
		}, discardLogger())

		var nilCtx context.Context
		if _, err := purger.PurgeOnce(nilCtx); err == nil { //nolint:staticcheck // SA1012: testing nil ctx guard
			t.Fatal("PurgeOnce(nil ctx) err = nil, want non-nil error")
		}
		if err := purger.Run(nilCtx); err == nil { //nolint:staticcheck // SA1012: testing nil ctx guard
			t.Fatal("Run(nil ctx) err = nil, want non-nil error")
		}

		// Purger with nil store must fail closed (NewPurger(nil, ...) returns a
		// non-nil *Purger with store==nil; guard lives in Run/PurgeOnce).
		np := outbox.NewPurger(nil, outbox.PurgerConfig{}, discardLogger())
		if np == nil {
			t.Fatal("NewPurger(nil, ...) returned nil *Purger; expected non-nil struct with nil store")
		}
		if _, err := np.PurgeOnce(context.Background()); err == nil {
			t.Fatal("PurgeOnce with nil store err = nil, want non-nil error")
		}
		if err := np.Run(context.Background()); err == nil {
			t.Fatal("Run with nil store err = nil, want non-nil error")
		}

		// Canceled ctx: Run must return nil (graceful shutdown).
		cctx, ccancel := context.WithCancel(context.Background())
		ccancel()
		if err := purger.Run(cctx); err != nil {
			t.Fatalf("Run(canceled ctx) err = %v, want nil", err)
		}
	})

	t.Run("idempotency_batch_purge_and_error_propagation", func(t *testing.T) {
		now := time.Unix(1_700_000_000, 0).UTC()
		stub := &stubPurgeStore{
			idempotencyRemain: 5,
		}
		purger := outbox.NewPurger(stub, outbox.PurgerConfig{
			BatchSize:         2,
			MaxBatchesPerTick: 10,
			Now:               func() time.Time { return now },
		}, discardLogger())

		stats, err := purger.PurgeOnce(context.Background())
		if err != nil {
			t.Fatalf("PurgeOnce: %v", err)
		}
		if stats.IdempotencyDeleted != 5 || stats.Batches != 3 {
			t.Fatalf("stats = %+v, want IdempotencyDeleted=5 Batches=3", stats)
		}

		sentinel := errors.New("idempotency store boom")
		stubErr := &stubPurgeStore{
			idempotencyRemain: 5,
			idempotencyErr:    sentinel,
		}
		purgerErr := outbox.NewPurger(stubErr, outbox.PurgerConfig{
			BatchSize:         2,
			MaxBatchesPerTick: 10,
			Now:               func() time.Time { return now },
		}, discardLogger())
		errStats, err := purgerErr.PurgeOnce(context.Background())
		if !errors.Is(err, sentinel) {
			t.Fatalf("PurgeOnce err = %v, want %v", err, sentinel)
		}
		if errStats.IdempotencyDeleted != 0 {
			t.Fatalf("errStats.IdempotencyDeleted = %d, want 0 (first batch failed)", errStats.IdempotencyDeleted)
		}
		if errStats.Batches != 0 {
			t.Fatalf("errStats.Batches = %d, want 0 (failed batch does not count)", errStats.Batches)
		}
	})

	t.Run("idempotency_batch_cap_respected", func(t *testing.T) {
		now := time.Unix(1_700_000_000, 0).UTC()
		stub := &stubPurgeStore{
			idempotencyRemain: 5,
		}
		purger := outbox.NewPurger(stub, outbox.PurgerConfig{
			BatchSize:         2,
			MaxBatchesPerTick: 1,
			Now:               func() time.Time { return now },
		}, discardLogger())

		stats, err := purger.PurgeOnce(context.Background())
		if err != nil {
			t.Fatalf("PurgeOnce: %v", err)
		}
		if stats.IdempotencyDeleted != 2 || stats.Batches != 1 {
			t.Fatalf("stats = %+v, want IdempotencyDeleted=2 Batches=1 (cap)", stats)
		}
		stub.mu.Lock()
		remaining := stub.idempotencyRemain
		stub.mu.Unlock()
		if remaining != 3 {
			t.Fatalf("stub.idempotencyRemain after capped tick = %d, want 3", remaining)
		}
	})

	t.Run("idempotency_24h_ttl_purge_zero_tombstones_sqlite", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "data", "core.db")
		db, store := openMigratedStore(t, dbPath)
		defer func() {
			if err := db.Close(); err != nil {
				t.Errorf("db.Close(): %v", err)
			}
		}()

		ctx := context.Background()
		t0 := time.Unix(1_700_000_000, 0).UTC()
		opID, err := identity.DeriveSoloOperatorID("1000")
		if err != nil {
			t.Fatalf("DeriveSoloOperatorID: %v", err)
		}

		key1 := ports.IdempotencyKey{
			TenantID:       identity.SoloLocalTenantUUID,
			OperatorID:     opID,
			RPCMethod:      "/archite.v1.ArchiteuthisService/StartRun",
			IdempotencyKey: "k-expire",
		}
		key2 := ports.IdempotencyKey{
			TenantID:       identity.SoloLocalTenantUUID,
			OperatorID:     opID,
			RPCMethod:      "/archite.v1.ArchiteuthisService/StartRun",
			IdempotencyKey: "k-keep",
		}
		digest := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

		if _, err := store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
			Key:              key1,
			RequestJCSSHA256: digest,
			NowUs:            t0.UnixMicro(),
			TTL:              ports.IdempotencyTTL,
		}, func(context.Context) ([]byte, func(), error) {
			return []byte("resp-1"), nil, nil
		}); err != nil {
			t.Fatalf("ExecuteIdempotent key1: %v", err)
		}
		if _, err := store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
			Key:              key2,
			RequestJCSSHA256: digest,
			NowUs:            t0.Add(2 * time.Hour).UnixMicro(),
			TTL:              ports.IdempotencyTTL,
		}, func(context.Context) ([]byte, func(), error) {
			return []byte("resp-2"), nil, nil
		}); err != nil {
			t.Fatalf("ExecuteIdempotent key2: %v", err)
		}

		now := t0.Add(23*time.Hour + 59*time.Minute)
		purger := outbox.NewPurger(store, outbox.PurgerConfig{
			BatchSize: 10,
			Now:       func() time.Time { return now },
		}, discardLogger())

		statsBefore, err := purger.PurgeOnce(ctx)
		if err != nil {
			t.Fatalf("PurgeOnce before TTL: %v", err)
		}
		if statsBefore.IdempotencyDeleted != 0 {
			t.Fatalf("IdempotencyDeleted before TTL = %d, want 0", statsBefore.IdempotencyDeleted)
		}

		// Exact boundary: retain_until_us < now_us is strict, so t0+24h exacto must NOT purge.
		now = t0.Add(24 * time.Hour)
		statsExact, err := purger.PurgeOnce(ctx)
		if err != nil {
			t.Fatalf("PurgeOnce at exact TTL boundary: %v", err)
		}
		if statsExact.IdempotencyDeleted != 0 {
			t.Fatalf("IdempotencyDeleted at exact t0+24h = %d, want 0 (strict <)", statsExact.IdempotencyDeleted)
		}

		// Past 24h for key1, still < 26h for key2.
		now = t0.Add(24*time.Hour + time.Second)
		statsAfter, err := purger.PurgeOnce(ctx)
		if err != nil {
			t.Fatalf("PurgeOnce after TTL: %v", err)
		}
		if statsAfter.IdempotencyDeleted != 1 {
			t.Fatalf("IdempotencyDeleted after TTL = %d, want 1", statsAfter.IdempotencyDeleted)
		}

		var totalRows int
		if err := db.Reader().QueryRowContext(
			ctx,
			`SELECT COUNT(*) FROM rpc_idempotency_keys WHERE idempotency_key IN ('k-expire', 'k-keep')`,
		).Scan(&totalRows); err != nil {
			t.Fatalf("count rpc_idempotency_keys: %v", err)
		}
		if totalRows != 1 {
			t.Fatalf("remaining test keys in rpc_idempotency_keys = %d, want 1 (zero tombstones for k-expire)", totalRows)
		}
		if _, err := store.GetIdempotencyKey(ctx, key1); !errors.Is(err, ports.ErrNotFound) {
			t.Fatalf("GetIdempotencyKey(key1) err = %v, want ErrNotFound", err)
		}
		if rec2, err := store.GetIdempotencyKey(ctx, key2); err != nil || string(rec2.ResponseBytes) != "resp-2" {
			t.Fatalf("GetIdempotencyKey(key2) = (%+v, %v), want resp-2", rec2, err)
		}
	})

	t.Run("extra_purge_hook_batches_and_error_propagation", func(t *testing.T) {
		now := time.Unix(1_700_000_000, 0).UTC()
		stub := &stubPurgeStore{}
		var extraRemain int64 = 5
		var calls int
		purger := outbox.NewPurger(stub, outbox.PurgerConfig{
			BatchSize:         2,
			MaxBatchesPerTick: 10,
			Now:               func() time.Time { return now },
			ExtraPurge: func(_ context.Context, gotNowUs int64, batchSize int) (int64, error) {
				calls++
				if gotNowUs != now.UTC().UnixMicro() || batchSize != 2 {
					return 0, errors.New("unexpected args")
				}
				n := min(extraRemain, int64(batchSize))
				extraRemain -= n
				return n, nil
			},
		}, discardLogger())

		stats, err := purger.PurgeOnce(context.Background())
		if err != nil {
			t.Fatalf("PurgeOnce: %v", err)
		}
		if stats.ExtraDeleted != 5 || stats.Batches != 3 || calls != 3 {
			t.Fatalf("stats = %+v calls=%d, want ExtraDeleted=5 Batches=3 calls=3", stats, calls)
		}

		sentinel := errors.New("extra purge boom")
		purgerErr := outbox.NewPurger(stub, outbox.PurgerConfig{
			BatchSize:         2,
			MaxBatchesPerTick: 10,
			Now:               func() time.Time { return now },
			ExtraPurge: func(context.Context, int64, int) (int64, error) {
				return 0, sentinel
			},
		}, discardLogger())
		if _, err := purgerErr.PurgeOnce(context.Background()); !errors.Is(err, sentinel) {
			t.Fatalf("PurgeOnce err = %v, want %v", err, sentinel)
		}
	})
}
