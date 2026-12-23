package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/archite-os/archite/server/internal/adapters/eventbus"
	"github.com/archite-os/archite/server/internal/adapters/outbox"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestDispatcher_LargeAttemptsBackoffNoOverflow(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	runID := mustUUIDv7At(t, now)

	randInputs := []float64{0.0, 0.5, 0.999999999999, 1.5, -0.5, math.NaN()}
	attemptCounts := []int64{10_000, 100_000, math.MaxInt64}

	for _, attempts := range attemptCounts {
		for _, rv := range randInputs {
			store := &stubOutboxStore{
				records: []ports.OutboxRecord{{
					Event: ports.Event{
						EventID:   mustUUIDv7At(t, now),
						TenantID:  identity.SoloLocalTenantUUID,
						RunID:     runID,
						RunSeq:    1,
						EventType: "ev.huge",
					},
					Status:   ports.OutboxStatusPending,
					Attempts: attempts,
				}},
			}
			sink := newTestSink(func(_ context.Context, _ ports.Event) error {
				return errors.New("transient")
			})
			disp := outbox.NewDispatcher(store, newTestPublisher(), outbox.DispatcherConfig{
				BaseRetryDelay: 100 * time.Millisecond,
				MaxRetryDelay:  30 * time.Second,
				JitterRatio:    0.5,
				Now:            func() time.Time { return now },
				RandFloat64:    func() float64 { return rv },
				Sink:           sink,
			}, discardLogger())

			n, err := disp.FlushOnce(ctx)
			if err != nil || n != 1 {
				t.Fatalf("FlushOnce(attempts=%d rv=%v) = (%d, %v), want (1, nil)", attempts, rv, n, err)
			}
			if len(store.outcomes) != 1 || store.outcomes[0].Kind != ports.OutcomeRetry {
				t.Fatalf("outcomes = %+v, want OutcomeRetry", store.outcomes)
			}
			delayUs := store.outcomes[0].NextAttemptAtUs - now.UnixMicro()
			minAllowed := (15 * time.Second).Microseconds() // 30s * (1 - 0.5)
			maxAllowed := (30 * time.Second).Microseconds()
			if delayUs < minAllowed || delayUs > maxAllowed {
				t.Fatalf("attempts=%d rv=%v delayUs=%d outside [%d, %d]", attempts, rv, delayUs, minAllowed, maxAllowed)
			}
		}
	}
}

func TestDispatcher_MultiTenantCrossBatchHOLAndQuarantineUnblock(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	db, store := openMigratedStore(t, dbPath)
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close(): %v", err)
		}
	}()

	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	runA := mustUUIDv7At(t, now)
	runB := mustUUIDv7At(t, now.Add(time.Millisecond))

	// Create shared runID runA under BOTH SoloLocal and Platform tenants, plus runB under SoloLocal.
	for _, tc := range []struct {
		tenant identity.TenantID
		runID  identity.BinaryUUID
	}{
		{identity.SoloLocalTenantUUID, runA},
		{identity.SoloLocalTenantUUID, runB},
		{identity.PlatformTenantUUID, runA},
	} {
		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID:    tc.tenant,
			RunID:       tc.runID,
			CreatedAtUs: now.UnixMicro(),
		}); err != nil {
			t.Fatalf("CreateRun: %v", err)
		}
	}

	// Emit SoloLocal/runA seq 1 & 2, and SoloLocal/runB seq 1.
	var resA1 ports.EmitResult
	for seq := 1; seq <= 2; seq++ {
		res, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:     identity.SoloLocalTenantUUID,
			RunID:        runA,
			EventType:    fmt.Sprintf("a.%d", seq),
			OccurredAtUs: now.UnixMicro() - 10 + int64(seq),
		})
		if err != nil {
			t.Fatalf("AtomicEmit A%d: %v", seq, err)
		}
		if seq == 1 {
			resA1 = res
		}
	}
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        runB,
		EventType:    "b.1",
		OccurredAtUs: now.UnixMicro() - 5,
	}); err != nil {
		t.Fatalf("AtomicEmit B1: %v", err)
	}

	var mode atomic.Int32 // 0=transient fail on SoloLocal/runA seq=1, 1=permanent on SoloLocal/runA seq=1
	sink := newTestSink(func(_ context.Context, ev ports.Event) error {
		if ev.TenantID == identity.SoloLocalTenantUUID && ev.RunID == runA && ev.RunSeq == 1 {
			switch mode.Load() {
			case 0:
				return errors.New("transient failure")
			case 1:
				return fmt.Errorf("%w: permanent poison", ports.ErrPermanent)
			}
		}
		return nil
	})
	pub := newTestPublisher()

	disp := outbox.NewDispatcher(store, pub, outbox.DispatcherConfig{
		BatchSize:      10,
		BaseRetryDelay: 100 * time.Millisecond,
		MaxRetryDelay:  time.Second,
		JitterRatio:    -1,
		Now:            func() time.Time { return now },
		Sink:           sink,
	}, discardLogger())

	// Cycle 1: SoloLocal/runA seq=1 fails transiently; seq=2 stays blocked; SoloLocal/runB seq=1 dispatches.
	n1, err := disp.FlushOnce(ctx)
	if err != nil || n1 != 2 {
		t.Fatalf("FlushOnce 1 = (%d, %v), want (2, nil)", n1, err)
	}
	if evs := pub.Events(); len(evs) != 1 || evs[0].RunID != runB || evs[0].RunSeq != 1 {
		t.Fatalf("after cycle 1 pub = %+v, want [runB seq=1]", evs)
	}

	// Emit Platform/runA seq=1 (same RunID, different TenantID) and SoloLocal/runB seq=2 while SoloLocal/runA seq=1 is retrying.
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:     identity.PlatformTenantUUID,
		RunID:        runA,
		EventType:    "platform.a.1",
		OccurredAtUs: now.UnixMicro() + 10,
	}); err != nil {
		t.Fatalf("AtomicEmit Platform/runA: %v", err)
	}
	if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        runB,
		EventType:    "b.2",
		OccurredAtUs: now.UnixMicro() + 11,
	}); err != nil {
		t.Fatalf("AtomicEmit B2: %v", err)
	}

	// Cycle 2 at now+50ms: Platform/runA seq=1 and SoloLocal/runB seq=2 dispatch; SoloLocal/runA seq=2 remains blocked.
	now = now.Add(50 * time.Millisecond)
	n2, err := disp.FlushOnce(ctx)
	if err != nil || n2 != 2 {
		t.Fatalf("FlushOnce 2 = (%d, %v), want (2, nil)", n2, err)
	}
	if evs := pub.Events(); len(evs) != 3 {
		t.Fatalf("after cycle 2 pub count = %d, want 3", len(evs))
	}

	// Cycle 3 at now+60ms (past 100ms backoff): SoloLocal/runA seq=1 fails transiently again -> seq=2 STILL blocked.
	now = now.Add(60 * time.Millisecond)
	n3, err := disp.FlushOnce(ctx)
	if err != nil || n3 != 1 {
		t.Fatalf("FlushOnce 3 = (%d, %v), want (1, nil)", n3, err)
	}
	if evs := pub.Events(); len(evs) != 3 {
		t.Fatalf("after cycle 3 pub count = %d, want 3 (A2 still blocked)", len(evs))
	}

	// Advance past 200ms backoff and mark SoloLocal/runA seq=1 as permanent error -> QUARANTINED.
	// In the same batch or immediately next FlushOnce, SoloLocal/runA seq=2 must NOT be blocked by QUARANTINED seq=1.
	now = now.Add(250 * time.Millisecond)
	mode.Store(1)
	n4, err := disp.FlushOnce(ctx)
	if err != nil {
		t.Fatalf("FlushOnce 4 (quarantine A1): %v", err)
	}
	if n4 != 1 {
		t.Fatalf("FlushOnce 4 outcomes = %d, want 1 (A1 quarantined)", n4)
	}

	// Explicit DB check: A1 row must be QUARANTINED before we assert A2 unblocks.
	var a1Status string
	if err := db.Reader().QueryRowContext(ctx,
		"SELECT status FROM outbox_events WHERE event_id = ?",
		resA1.Event.EventID,
	).Scan(&a1Status); err != nil {
		t.Fatalf("query A1 status after quarantine: %v", err)
	}
	if a1Status != "QUARANTINED" {
		t.Fatalf("A1 status = %q, want QUARANTINED", a1Status)
	}

	n5, err := disp.FlushOnce(ctx)
	if err != nil {
		t.Fatalf("FlushOnce 5 (drain A2): %v", err)
	}
	if n5 != 1 {
		t.Fatalf("FlushOnce 5 outcomes = %d, want 1 (A2 unblocked)", n5)
	}

	finalPub := pub.Events()
	if len(finalPub) != 4 {
		t.Fatalf("final pub count = %d, want 4", len(finalPub))
	}
	last := finalPub[3]
	if last.TenantID != identity.SoloLocalTenantUUID || last.RunID != runA || last.RunSeq != 2 {
		t.Fatalf("final published = %+v, want SoloLocal/runA seq=2", last)
	}
}

func TestDispatcher_LastErrorUTF8SafeTruncation(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	db, store := openMigratedStore(t, dbPath)
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close(): %v", err)
		}
	}()

	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	runID := mustUUIDv7At(t, now)
	res, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        runID,
		EventType:    "poison.utf8",
		OccurredAtUs: now.UnixMicro(),
		Run:          &ports.RunMutation{Create: true, Status: ports.RunStatusRunning},
	})
	if err != nil {
		t.Fatalf("AtomicEmit: %v", err)
	}

	// Place 4-byte emoji runes right across the 1021-byte truncation boundary.
	msg := strings.Repeat("a", 1000) + strings.Repeat("🚀", 20)
	sink := newTestSink(func(_ context.Context, _ ports.Event) error {
		return fmt.Errorf("%w: %s", ports.ErrPermanent, msg)
	})
	disp := outbox.NewDispatcher(store, newTestPublisher(), outbox.DispatcherConfig{
		Now:  func() time.Time { return now },
		Sink: sink,
	}, discardLogger())

	n, err := disp.FlushOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("FlushOnce = (%d, %v), want (1, nil)", n, err)
	}

	var status, lastErr string
	if err := db.Reader().QueryRowContext(ctx,
		"SELECT status, last_error FROM outbox_events WHERE event_id = ?",
		res.Event.EventID,
	).Scan(&status, &lastErr); err != nil {
		t.Fatalf("query outbox: %v", err)
	}
	if status != "QUARANTINED" {
		t.Fatalf("status = %s, want QUARANTINED", status)
	}
	if len(lastErr) > 1024 || !strings.HasSuffix(lastErr, "...") {
		t.Fatalf("lastErr len=%d suffix=%q, want <= 1024 ending with '...'", len(lastErr), lastErr[max(0, len(lastErr)-6):])
	}
	if !utf8.ValidString(lastErr) {
		t.Fatalf("lastErr is invalid UTF-8 after truncation")
	}
}

func TestConcurrent_AtomicEmit_Dispatcher_Purger_ReplayAfter_UnderRace(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	db, store := openMigratedStore(t, dbPath)
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close(): %v", err)
		}
	}()

	ctx := context.Background()
	bus := eventbus.New(eventbus.Config{BufferSize: 16})
	defer func() { _ = bus.Close() }()

	sub, err := bus.SubscribeAll()
	if err != nil {
		t.Fatalf("SubscribeAll: %v", err)
	}
	defer sub.Close()

	baseNow := time.Unix(1_700_000_000, 0).UTC()
	var clockOffsetUs atomic.Int64
	clockNow := func() time.Time {
		return baseNow.Add(time.Duration(clockOffsetUs.Load()) * time.Microsecond)
	}

	var delivered atomic.Int64
	sink := newTestSink(func(_ context.Context, ev ports.Event) error {
		if len(ev.Payload) == 0 || ev.Payload[0] != '{' {
			return fmt.Errorf("%w: unexpected payload", ports.ErrPermanent)
		}
		delivered.Add(1)
		return nil
	})
	disp := outbox.NewDispatcher(store, bus, outbox.DispatcherConfig{
		BatchSize:    16,
		PollInterval: 10 * time.Millisecond,
		Now:          clockNow,
		Sink:         sink,
	}, discardLogger())
	store.SetOutboxWakeup(disp.Notify)

	purger := outbox.NewPurger(store, outbox.PurgerConfig{
		Interval:                  5 * time.Millisecond,
		OutboxDispatchedRetention: 10 * time.Millisecond,
		BatchSize:                 10,
		MaxBatchesPerTick:         5,
		Now:                       clockNow,
	}, discardLogger())

	const numRuns = 4
	runs := make([]identity.BinaryUUID, numRuns)
	for i := 0; i < numRuns; i++ {
		runs[i] = mustUUIDv7At(t, baseNow.Add(time.Duration(i)*time.Millisecond))
		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runs[i],
			Status:      ports.RunStatusRunning,
			CreatedAtUs: baseNow.UnixMicro(),
		}); err != nil {
			t.Fatalf("CreateRun %d: %v", i, err)
		}
	}

	bgCtx, bgCancel := context.WithCancel(ctx)
	var bgWG sync.WaitGroup
	bgWG.Add(3)
	go func() {
		defer bgWG.Done()
		if err := disp.Run(bgCtx); err != nil {
			t.Errorf("Dispatcher.Run: %v", err)
		}
	}()
	go func() {
		defer bgWG.Done()
		if err := purger.Run(bgCtx); err != nil {
			t.Errorf("Purger.Run: %v", err)
		}
	}()
	go func() {
		defer bgWG.Done()
		for {
			select {
			case <-bgCtx.Done():
				return
			case _, ok := <-sub.Events():
				if !ok {
					return
				}
			case _, ok := <-sub.Resync():
				if !ok {
					return
				}
			}
		}
	}()

	const writersPerRun = 2
	const eventsPerWriter = 15
	totalExpected := numRuns * writersPerRun * eventsPerWriter

	var workersWG sync.WaitGroup
	errCh := make(chan error, 32)

	// Writers hammering AtomicEmit across shared runs.
	for r := 0; r < numRuns; r++ {
		runID := runs[r]
		for w := 0; w < writersPerRun; w++ {
			workersWG.Add(1)
			go func(runID identity.BinaryUUID, idx int) {
				defer workersWG.Done()
				for i := 0; i < eventsPerWriter; i++ {
					payload := []byte(fmt.Sprintf(`{"w":%d,"i":%d}`, idx, i))
					_, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
						TenantID:        identity.SoloLocalTenantUUID,
						RunID:           runID,
						EventType:       "stress.step",
						Payload:         payload,
						OccurredAtUs:    baseNow.UnixMicro() + int64(i),
						ReplayRetention: ports.MinReplayRetention,
					})
					if err != nil {
						errCh <- fmt.Errorf("AtomicEmit: %w", err)
						return
					}
					payload[0] = 'X' // mutate caller slice post-emit
				}
			}(runID, w)
		}
	}

	// Advance fake clock past 5m mid-flight so Purger actively deletes replay and dispatched rows concurrently.
	workersWG.Add(1)
	go func() {
		defer workersWG.Done()
		time.Sleep(15 * time.Millisecond)
		clockOffsetUs.Store((6 * time.Minute).Microseconds())
	}()

	// Concurrent ReplayAfter readers verifying strict run_seq monotonicity across live purges.
	readersDone := make(chan struct{})
	var readersWG sync.WaitGroup
	for r := 0; r < numRuns; r++ {
		readersWG.Add(1)
		go func(runID identity.BinaryUUID) {
			defer readersWG.Done()
			afterSeq := int64(0)
			for {
				select {
				case <-readersDone:
					return
				default:
				}
				evs, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
					TenantID:    identity.SoloLocalTenantUUID,
					RunID:       runID,
					AfterRunSeq: afterSeq,
					Limit:       20,
				})
				if errors.Is(err, ports.ErrResyncRequired) {
					// Resync cursor forward safely when purge passes reader.
					runState, gErr := store.GetRun(ctx, identity.SoloLocalTenantUUID, runID)
					if gErr != nil {
						errCh <- fmt.Errorf("GetRun during resync: %w", gErr)
						return
					}
					if runState.NextRunSeq > 1 {
						afterSeq = runState.NextRunSeq - 1
					}
					continue
				}
				if err != nil {
					errCh <- fmt.Errorf("ReplayAfter: %w", err)
					return
				}
				for _, ev := range evs {
					if ev.RunSeq != afterSeq+1 {
						errCh <- fmt.Errorf("non-contiguous ReplayAfter seq for run %s: got %d after %d", runID, ev.RunSeq, afterSeq)
						return
					}
					afterSeq = ev.RunSeq
				}
			}
		}(runs[r])
	}

	workersWG.Wait()

	deadline := time.Now().Add(5 * time.Second)
	for {
		health, hErr := store.GetOutboxHealth(ctx, clockNow().UnixMicro())
		if hErr != nil {
			t.Fatalf("GetOutboxHealth during wait: %v", hErr)
		}
		if delivered.Load() >= int64(totalExpected) && health.PendingCount == 0 {
			break
		}
		if time.Now().After(deadline) {
			close(readersDone)
			readersWG.Wait()
			bgCancel()
			bgWG.Wait()
			t.Fatalf("timed out waiting for deliveries/commit: delivered=%d/%d pending=%d", delivered.Load(), totalExpected, health.PendingCount)
		}
		time.Sleep(10 * time.Millisecond)
	}

	close(readersDone)
	readersWG.Wait()
	bgCancel()
	bgWG.Wait()

	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent error: %v", err)
	}

	// Verify zero run_seq gaps per run and zero remaining pending/quarantined rows.
	wantPerRun := int64(writersPerRun * eventsPerWriter)
	for i, runID := range runs {
		r, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, runID)
		if err != nil {
			t.Fatalf("GetRun %d: %v", i, err)
		}
		if r.NextRunSeq != wantPerRun+1 {
			t.Fatalf("run %d NextRunSeq = %d, want %d", i, r.NextRunSeq, wantPerRun+1)
		}
	}
	health, err := store.GetOutboxHealth(ctx, clockNow().UnixMicro())
	if err != nil {
		t.Fatalf("GetOutboxHealth: %v", err)
	}
	if health.PendingCount != 0 || health.QuarantinedCount != 0 {
		t.Fatalf("final health = %+v, want Pending=0 Quarantined=0", health)
	}
}
