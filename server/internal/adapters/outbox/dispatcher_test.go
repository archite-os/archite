package outbox_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/archite-os/archite/server/internal/adapters/outbox"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type testSink struct {
	mu      sync.Mutex
	fn      func(ctx context.Context, ev ports.Event) error
	events  []ports.Event
	notifyC chan struct{}
}

func newTestSink(fn func(ctx context.Context, ev ports.Event) error) *testSink {
	return &testSink{
		fn:      fn,
		notifyC: make(chan struct{}, 64),
	}
}

func (s *testSink) Deliver(ctx context.Context, ev ports.Event) error {
	if s.fn != nil {
		if err := s.fn(ctx, ev); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.mu.Unlock()
	select {
	case s.notifyC <- struct{}{}:
	default:
	}
	return nil
}

func (s *testSink) Events() []ports.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ports.Event, len(s.events))
	copy(out, s.events)
	return out
}

type testPublisher struct {
	mu      sync.Mutex
	fn      func(ev ports.Event) error
	events  []ports.Event
	notifyC chan struct{}
}

func newTestPublisher() *testPublisher {
	return &testPublisher{
		notifyC: make(chan struct{}, 64),
	}
}

func (p *testPublisher) Publish(ev ports.Event) error {
	if p.fn != nil {
		if err := p.fn(ev); err != nil {
			return err
		}
	}
	p.mu.Lock()
	p.events = append(p.events, ev)
	p.mu.Unlock()
	select {
	case p.notifyC <- struct{}{}:
	default:
	}
	return nil
}

func (p *testPublisher) Events() []ports.Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]ports.Event, len(p.events))
	copy(out, p.events)
	return out
}

type stubOutboxStore struct {
	mu          sync.Mutex
	records     []ports.OutboxRecord
	outcomes    []ports.OutboxOutcome
	hasHotWrite bool
	fetchErr    error
	applyErr    error
}

func (s *stubOutboxStore) FetchDueOutboxBatch(_ context.Context, _ int64, limit int) ([]ports.OutboxRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fetchErr != nil {
		return nil, s.fetchErr
	}
	n := len(s.records)
	if limit > 0 && limit < n {
		n = limit
	}
	out := make([]ports.OutboxRecord, n)
	copy(out, s.records[:n])
	return out, nil
}

func (s *stubOutboxStore) ApplyOutboxBatchOutcomes(_ context.Context, outcomes []ports.OutboxOutcome) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.applyErr != nil {
		return s.applyErr
	}
	s.outcomes = append(s.outcomes, outcomes...)
	return nil
}

func (s *stubOutboxStore) GetOutboxHealth(_ context.Context, _ int64) (ports.OutboxHealth, error) {
	return ports.OutboxHealth{}, nil
}

func (s *stubOutboxStore) HasHotWrites() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hasHotWrite
}

func openMigratedStore(t *testing.T, dbPath string) (*sqlite.DB, *sqlite.ControlPlaneStore) {
	t.Helper()
	ctx := context.Background()
	db, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open(%q): %v", dbPath, err)
	}
	if err := migrations.Migrate(ctx, db); err != nil {
		_ = db.Close()
		t.Fatalf("migrations.Migrate: %v", err)
	}
	if err := migrations.SeedSystemTenants(ctx, db); err != nil {
		_ = db.Close()
		t.Fatalf("migrations.SeedSystemTenants: %v", err)
	}
	return db, sqlite.NewControlPlaneStore(db)
}

func mustUUIDv7At(t *testing.T, ts time.Time) identity.BinaryUUID {
	t.Helper()
	id, err := identity.NewUUIDv7At(ts)
	if err != nil {
		t.Fatalf("NewUUIDv7At: %v", err)
	}
	return id
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func waitForCount(t *testing.T, notifyC <-chan struct{}, countFn func() int, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for countFn() < want {
		select {
		case <-notifyC:
		case <-deadline.C:
			t.Fatalf("timed out waiting for count >= %d (got %d)", want, countFn())
		}
	}
}

func TestInvariant_ST03_NoGapOnRestart(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	ctx := context.Background()

	db1, store1 := openMigratedStore(t, dbPath)
	runID := mustUUIDv7At(t, time.Unix(1_700_000_000, 0).UTC())
	const totalEvents = 5

	for i := 1; i <= totalEvents; i++ {
		var runMut *ports.RunMutation
		if i == 1 {
			runMut = &ports.RunMutation{Create: true, Status: ports.RunStatusRunning}
		}
		if _, err := store1.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:     identity.SoloLocalTenantUUID,
			RunID:        runID,
			EventType:    fmt.Sprintf("step.%d", i),
			Payload:      []byte(fmt.Sprintf(`{"seq":%d}`, i)),
			OccurredAtUs: 1_700_000_000_000_000 + int64(i),
			Run:          runMut,
		}); err != nil {
			_ = db1.Close()
			t.Fatalf("AtomicEmit %d: %v", i, err)
		}
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("db1.Close(): %v", err)
	}

	// Reopen core.db with existing PENDING rows; Run must flush immediately without PollInterval wait.
	db2, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("reopen sqlite.Open: %v", err)
	}
	defer func() {
		if err := db2.Close(); err != nil {
			t.Errorf("db2.Close(): %v", err)
		}
	}()
	store2 := sqlite.NewControlPlaneStore(db2)

	sink := newTestSink(nil)
	pub := newTestPublisher()
	disp := outbox.NewDispatcher(store2, pub, outbox.DispatcherConfig{
		BatchSize:    2,
		PollInterval: 10 * time.Second,
		Sink:         sink,
	}, discardLogger())

	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() {
		runDone <- disp.Run(runCtx)
	}()

	waitForCount(t, pub.notifyC, func() int { return len(pub.Events()) }, totalEvents, 3*time.Second)

	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Dispatcher.Run: %v", err)
	}

	sinkEvents := sink.Events()
	pubEvents := pub.Events()
	if len(sinkEvents) != totalEvents || len(pubEvents) != totalEvents {
		t.Fatalf("delivered sink=%d pub=%d, want %d", len(sinkEvents), len(pubEvents), totalEvents)
	}
	for i := 0; i < totalEvents; i++ {
		wantSeq := int64(i + 1)
		if sinkEvents[i].RunSeq != wantSeq {
			t.Fatalf("sink[%d].RunSeq = %d, want %d", i, sinkEvents[i].RunSeq, wantSeq)
		}
		if pubEvents[i].RunSeq != wantSeq {
			t.Fatalf("pub[%d].RunSeq = %d, want %d", i, pubEvents[i].RunSeq, wantSeq)
		}
	}

	// Explicit per-row status: all 5 rows must be DISPATCHED (health alone
	// implies this but a direct assertion is clearer on failure).
	rows, err := db2.Reader().QueryContext(ctx, "SELECT DISTINCT status FROM outbox_events")
	if err != nil {
		t.Fatalf("SELECT DISTINCT status: %v", err)
	}
	var statuses []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			_ = rows.Close()
			t.Fatalf("scan status: %v", err)
		}
		statuses = append(statuses, s)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		t.Fatalf("rows.Err(): %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("rows.Close(): %v", err)
	}
	if len(statuses) != 1 || statuses[0] != "DISPATCHED" {
		t.Fatalf("outbox statuses after flush = %v, want [DISPATCHED]", statuses)
	}

	health, err := store2.GetOutboxHealth(ctx, time.Now().UTC().UnixMicro())
	if err != nil {
		t.Fatalf("GetOutboxHealth: %v", err)
	}
	if health.PendingCount != 0 || health.QuarantinedCount != 0 {
		t.Fatalf("health after restart flush = %+v, want Pending=0 Quarantined=0", health)
	}
}

func TestInvariant_ST03_QuarantinePoisonOnly(t *testing.T) {
	t.Run("transient_backoff_with_jitter_then_recover", func(t *testing.T) {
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
			EventType:    "run.started",
			OccurredAtUs: now.UnixMicro(),
			Run:          &ports.RunMutation{Create: true, Status: ports.RunStatusRunning},
		})
		if err != nil {
			t.Fatalf("AtomicEmit: %v", err)
		}

		// r=1.0 -> factor = 1 + 0.2*(2*1 - 1) = 1.2 (clamped from r>=1 to Nextafter(1,0) ~ 1.2).
		var failRemaining atomic.Int32
		failRemaining.Store(3)
		sink := newTestSink(func(_ context.Context, _ ports.Event) error {
			if failRemaining.Add(-1) >= 0 {
				return errors.New("temporary downstream timeout")
			}
			return nil
		})
		pub := newTestPublisher()

		randVal := 0.5 // exact 1.0x multiplier for deterministic progression first, then 0.0 -> 0.8x
		disp := outbox.NewDispatcher(store, pub, outbox.DispatcherConfig{
			BaseRetryDelay: 100 * time.Millisecond,
			MaxRetryDelay:  350 * time.Millisecond,
			JitterRatio:    0.2,
			Now:            func() time.Time { return now },
			RandFloat64:    func() float64 { return randVal },
			Sink:           sink,
		}, discardLogger())

		// Attempt 0 fails -> 100ms * 1.0 = 100ms.
		if _, err := disp.FlushOnce(ctx); err != nil {
			t.Fatalf("FlushOnce 1: %v", err)
		}
		var status string
		var attempts int64
		var nextAttemptUs int64
		var lastErr string
		readRow := func() {
			t.Helper()
			if err := db.Reader().QueryRowContext(ctx,
				"SELECT status, attempts, next_attempt_at_us, last_error FROM outbox_events WHERE event_id = ?",
				res.Event.EventID,
			).Scan(&status, &attempts, &nextAttemptUs, &lastErr); err != nil {
				t.Fatalf("query outbox row: %v", err)
			}
		}
		readRow()
		if status != "PENDING" || attempts != 1 {
			t.Fatalf("after fail 1: status=%s attempts=%d, want PENDING/1", status, attempts)
		}
		if want := now.UnixMicro() + (100 * time.Millisecond).Microseconds(); nextAttemptUs != want {
			t.Fatalf("after fail 1: nextAttemptUs=%d, want %d", nextAttemptUs, want)
		}
		if len(pub.Events()) != 0 {
			t.Fatalf("published on transient failure: %d", len(pub.Events()))
		}

		// Before retry due -> nothing fetched.
		now = now.Add(50 * time.Millisecond)
		n, err := disp.FlushOnce(ctx)
		if err != nil || n != 0 {
			t.Fatalf("early FlushOnce = (%d, %v), want (0, nil)", n, err)
		}

		// Attempt 1 fails with r=0.0 -> 200ms * (1 - 0.2) = 160ms.
		now = time.UnixMicro(nextAttemptUs).UTC()
		randVal = 0.0
		if _, err := disp.FlushOnce(ctx); err != nil {
			t.Fatalf("FlushOnce 2: %v", err)
		}
		readRow()
		if status != "PENDING" || attempts != 2 {
			t.Fatalf("after fail 2: status=%s attempts=%d, want PENDING/2", status, attempts)
		}
		if want := now.UnixMicro() + (160 * time.Millisecond).Microseconds(); nextAttemptUs != want {
			t.Fatalf("after fail 2: nextAttemptUs=%d, want %d", nextAttemptUs, want)
		}

		// Attempt 2 fails with r=1.0 -> min(400ms, MaxRetryDelay=350ms) * 1.2 clamped to MaxRetryDelay=350ms.
		now = time.UnixMicro(nextAttemptUs).UTC()
		randVal = 0.999999999999
		if _, err := disp.FlushOnce(ctx); err != nil {
			t.Fatalf("FlushOnce 3: %v", err)
		}
		readRow()
		if status != "PENDING" || attempts != 3 {
			t.Fatalf("after fail 3: status=%s attempts=%d, want PENDING/3", status, attempts)
		}
		if want := now.UnixMicro() + (350 * time.Millisecond).Microseconds(); nextAttemptUs != want {
			t.Fatalf("after fail 3: nextAttemptUs=%d, want %d (clamped to MaxRetryDelay)", nextAttemptUs, want)
		}

		// Attempt 3 succeeds -> DISPATCHED and published once.
		now = time.UnixMicro(nextAttemptUs).UTC()
		if n, err := disp.FlushOnce(ctx); err != nil || n != 1 {
			t.Fatalf("FlushOnce recover = (%d, %v), want (1, nil)", n, err)
		}
		readRow()
		if status != "DISPATCHED" || lastErr != "" {
			t.Fatalf("after recover: status=%s lastErr=%q, want DISPATCHED/empty", status, lastErr)
		}
		if len(pub.Events()) != 1 || pub.Events()[0].EventID != res.Event.EventID {
			t.Fatalf("pubEvents = %+v, want event %s", pub.Events(), res.Event.EventID)
		}
	})

	t.Run("permanent_error_quarantines_without_blocking_next_seq", func(t *testing.T) {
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

		ev1, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:     identity.SoloLocalTenantUUID,
			RunID:        runID,
			EventType:    "poison.ev",
			OccurredAtUs: now.UnixMicro() - 2,
			Run:          &ports.RunMutation{Create: true, Status: ports.RunStatusRunning},
		})
		if err != nil {
			t.Fatalf("AtomicEmit 1: %v", err)
		}
		ev2, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:     identity.SoloLocalTenantUUID,
			RunID:        runID,
			EventType:    "healthy.ev",
			OccurredAtUs: now.UnixMicro() - 1,
		})
		if err != nil {
			t.Fatalf("AtomicEmit 2: %v", err)
		}

		longErr := fmt.Errorf("%w: %s", ports.ErrPermanent, strings.Repeat("x", 2048))
		sink := newTestSink(func(_ context.Context, ev ports.Event) error {
			if ev.EventID == ev1.Event.EventID {
				return longErr
			}
			return nil
		})
		pub := newTestPublisher()

		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
		disp := outbox.NewDispatcher(store, pub, outbox.DispatcherConfig{
			Now:  func() time.Time { return now },
			Sink: sink,
		}, logger)

		n, err := disp.FlushOnce(ctx)
		if err != nil || n != 2 {
			t.Fatalf("FlushOnce = (%d, %v), want (2, nil)", n, err)
		}

		var status, lastErr string
		if err := db.Reader().QueryRowContext(ctx,
			"SELECT status, last_error FROM outbox_events WHERE event_id = ?",
			ev1.Event.EventID,
		).Scan(&status, &lastErr); err != nil {
			t.Fatalf("query ev1: %v", err)
		}
		if status != "QUARANTINED" {
			t.Fatalf("ev1 status = %s, want QUARANTINED", status)
		}
		if len(lastErr) > 1024 || !strings.HasSuffix(lastErr, "...") {
			t.Fatalf("ev1 last_error len=%d suffix=%q, want truncated <= 1024 ending in '...'", len(lastErr), lastErr[max(0, len(lastErr)-10):])
		}

		// Subsequent run_seq=2 of the same run must dispatch and publish normally.
		pubEvents := pub.Events()
		if len(pubEvents) != 1 || pubEvents[0].EventID != ev2.Event.EventID {
			t.Fatalf("pubEvents = %+v, want only ev2 (%s)", pubEvents, ev2.Event.EventID)
		}
		if !strings.Contains(logBuf.String(), "level=ERROR") {
			t.Fatalf("expected slog.Error log on quarantine, got: %s", logBuf.String())
		}
	})

	t.Run("structural_invalid_record_quarantines_without_publish", func(t *testing.T) {
		ctx := context.Background()
		now := time.Unix(1_700_000_000, 0).UTC()
		validID := mustUUIDv7At(t, now)
		validRun := mustUUIDv7At(t, now.Add(time.Millisecond))

		cases := []struct {
			name string
			ev   ports.Event
		}{
			{
				name: "bad_event_id",
				ev: ports.Event{
					EventID:   identity.BinaryUUID{1, 2, 3},
					TenantID:  identity.SoloLocalTenantUUID,
					RunID:     validRun,
					RunSeq:    1,
					EventType: "ev",
				},
			},
			{
				name: "zero_tenant_id",
				ev: ports.Event{
					EventID:   validID,
					RunID:     validRun,
					RunSeq:    1,
					EventType: "ev",
				},
			},
			{
				name: "bad_run_id",
				ev: ports.Event{
					EventID:   validID,
					TenantID:  identity.SoloLocalTenantUUID,
					RunSeq:    1,
					EventType: "ev",
				},
			},
			{
				name: "zero_run_seq",
				ev: ports.Event{
					EventID:   validID,
					TenantID:  identity.SoloLocalTenantUUID,
					RunID:     validRun,
					RunSeq:    0,
					EventType: "ev",
				},
			},
			{
				name: "empty_event_type",
				ev: ports.Event{
					EventID:  validID,
					TenantID: identity.SoloLocalTenantUUID,
					RunID:    validRun,
					RunSeq:   1,
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				store := &stubOutboxStore{
					records: []ports.OutboxRecord{{Event: tc.ev, Status: ports.OutboxStatusPending}},
				}
				pub := newTestPublisher()
				var logBuf bytes.Buffer
				logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelError}))
				disp := outbox.NewDispatcher(store, pub, outbox.DispatcherConfig{
					Now: func() time.Time { return now },
				}, logger)

				n, err := disp.FlushOnce(ctx)
				if err != nil || n != 1 {
					t.Fatalf("FlushOnce = (%d, %v), want (1, nil)", n, err)
				}
				if len(store.outcomes) != 1 || store.outcomes[0].Kind != ports.OutcomeQuarantined {
					t.Fatalf("outcomes = %+v, want single OutcomeQuarantined", store.outcomes)
				}
				if len(pub.Events()) != 0 {
					t.Fatalf("expected 0 published events for invalid record")
				}
				if !strings.Contains(logBuf.String(), "level=ERROR") {
					t.Fatalf("expected ERROR log, got %q", logBuf.String())
				}
			})
		}
	})

	t.Run("nil_sink_local_only_mode_never_quarantines", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "data", "core.db")
		db, store := openMigratedStore(t, dbPath)
		defer func() {
			if err := db.Close(); err != nil {
				t.Errorf("db.Close(): %v", err)
			}
		}()

		ctx := context.Background()
		runID := mustUUIDv7At(t, time.Unix(1_700_000_000, 0).UTC())
		res, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:  identity.SoloLocalTenantUUID,
			RunID:     runID,
			EventType: "local.ev",
			Run:       &ports.RunMutation{Create: true, Status: ports.RunStatusRunning},
		})
		if err != nil {
			t.Fatalf("AtomicEmit: %v", err)
		}

		pub := newTestPublisher()
		disp := outbox.NewDispatcher(store, pub, outbox.DispatcherConfig{
			Sink: nil,
		}, discardLogger())

		n, err := disp.FlushOnce(ctx)
		if err != nil || n != 1 {
			t.Fatalf("FlushOnce = (%d, %v), want (1, nil)", n, err)
		}
		if len(pub.Events()) != 1 || pub.Events()[0].EventID != res.Event.EventID {
			t.Fatalf("pubEvents = %+v, want %s", pub.Events(), res.Event.EventID)
		}
		health, err := store.GetOutboxHealth(ctx, time.Now().UTC().UnixMicro())
		if err != nil {
			t.Fatalf("GetOutboxHealth: %v", err)
		}
		if health.PendingCount != 0 || health.QuarantinedCount != 0 {
			t.Fatalf("health = %+v, want all zero", health)
		}
	})
}

func TestDispatcher_WakeupAndPerRunOrdering(t *testing.T) {
	t.Run("wakeup_notifies_promptly_and_drains_full_batches", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "data", "core.db")
		db, store := openMigratedStore(t, dbPath)
		defer func() {
			if err := db.Close(); err != nil {
				t.Errorf("db.Close(): %v", err)
			}
		}()

		ctx := context.Background()
		runID := mustUUIDv7At(t, time.Unix(1_700_000_000, 0).UTC())
		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID: identity.SoloLocalTenantUUID,
			RunID:    runID,
		}); err != nil {
			t.Fatalf("CreateRun: %v", err)
		}

		sink := newTestSink(nil)
		pub := newTestPublisher()
		disp := outbox.NewDispatcher(store, pub, outbox.DispatcherConfig{
			BatchSize:    2,
			PollInterval: 10 * time.Second,
			Sink:         sink,
		}, discardLogger())
		store.SetOutboxWakeup(disp.Notify)

		runCtx, cancel := context.WithCancel(ctx)
		runDone := make(chan error, 1)
		go func() {
			runDone <- disp.Run(runCtx)
		}()

		// Give Run a brief moment to complete initial empty flush and park on wakeupCh.
		time.Sleep(20 * time.Millisecond)

		start := time.Now()
		const total = 5
		for i := 1; i <= total; i++ {
			if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:  identity.SoloLocalTenantUUID,
				RunID:     runID,
				EventType: "ev.fast",
			}); err != nil {
				t.Fatalf("AtomicEmit %d: %v", i, err)
			}
		}

		waitForCount(t, pub.notifyC, func() int { return len(pub.Events()) }, total, time.Second)
		if elapsed := time.Since(start); elapsed >= 2*time.Second {
			t.Fatalf("wakeup took %v, expected prompt dispatch << PollInterval", elapsed)
		}

		cancel()
		if err := <-runDone; err != nil {
			t.Fatalf("Dispatcher.Run: %v", err)
		}
		events := pub.Events()
		for i, ev := range events {
			if ev.RunSeq != int64(i+1) {
				t.Fatalf("events[%d].RunSeq = %d, want %d", i, ev.RunSeq, i+1)
			}
		}
	})

	t.Run("same_batch_and_cross_batch_hol_blocking_per_run", func(t *testing.T) {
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

		for _, r := range []identity.BinaryUUID{runA, runB} {
			if _, err := store.CreateRun(ctx, ports.CreateRunParams{
				TenantID:    identity.SoloLocalTenantUUID,
				RunID:       r,
				CreatedAtUs: now.UnixMicro(),
			}); err != nil {
				t.Fatalf("CreateRun: %v", err)
			}
		}

		for i := 1; i <= 3; i++ {
			if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:     identity.SoloLocalTenantUUID,
				RunID:        runA,
				EventType:    "a.ev",
				OccurredAtUs: now.UnixMicro() - 10 + int64(i),
			}); err != nil {
				t.Fatalf("AtomicEmit A%d: %v", i, err)
			}
		}
		for i := 1; i <= 2; i++ {
			if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:     identity.SoloLocalTenantUUID,
				RunID:        runB,
				EventType:    "b.ev",
				OccurredAtUs: now.UnixMicro() - 10 + int64(i),
			}); err != nil {
				t.Fatalf("AtomicEmit B%d: %v", i, err)
			}
		}

		var blockA1 atomic.Bool
		blockA1.Store(true)
		sink := newTestSink(func(_ context.Context, ev ports.Event) error {
			if ev.RunID == runA && ev.RunSeq == 1 && blockA1.Load() {
				return errors.New("transient A1 failure")
			}
			return nil
		})
		pub := newTestPublisher()

		disp := outbox.NewDispatcher(store, pub, outbox.DispatcherConfig{
			BatchSize:      10,
			BaseRetryDelay: 100 * time.Millisecond,
			MaxRetryDelay:  time.Second,
			JitterRatio:    -1, // clamped to 0 for exact timing
			Now:            func() time.Time { return now },
			Sink:           sink,
		}, discardLogger())

		// Batch 1: A1 fails transiently -> A2 & A3 skipped in same batch; B1 & B2 succeed.
		n1, err := disp.FlushOnce(ctx)
		if err != nil {
			t.Fatalf("FlushOnce 1: %v", err)
		}
		if n1 != 3 { // A1 retry + B1 dispatch + B2 dispatch
			t.Fatalf("FlushOnce 1 outcomes = %d, want 3", n1)
		}
		gotPub1 := pub.Events()
		if len(gotPub1) != 2 || gotPub1[0].RunID != runB || gotPub1[0].RunSeq != 1 || gotPub1[1].RunID != runB || gotPub1[1].RunSeq != 2 {
			t.Fatalf("after batch 1 pub = %+v, want [B1, B2]", gotPub1)
		}

		// Cross-batch HOL check before A1 retry is due: A2 and A3 must NOT be fetched or dispatched.
		now = now.Add(50 * time.Millisecond)
		n2, err := disp.FlushOnce(ctx)
		if err != nil || n2 != 0 {
			t.Fatalf("FlushOnce cross-batch HOL = (%d, %v), want (0, nil)", n2, err)
		}

		// Advance past A1 retry deadline and unblock A1: A1 dispatches first, then A2 and A3 unblock.
		now = now.Add(60 * time.Millisecond)
		blockA1.Store(false)
		n3, err := disp.FlushOnce(ctx)
		if err != nil || n3 != 1 {
			t.Fatalf("FlushOnce recovery A1 = (%d, %v), want (1, nil)", n3, err)
		}
		n4, err := disp.FlushOnce(ctx)
		if err != nil || n4 != 2 {
			t.Fatalf("FlushOnce recovery A2..A3 = (%d, %v), want (2, nil)", n4, err)
		}

		allPub := pub.Events()
		if len(allPub) != 5 {
			t.Fatalf("total pub = %d, want 5", len(allPub))
		}
		for idx, wantSeq := range []int64{1, 2, 3} {
			ev := allPub[2+idx]
			if ev.RunID != runA || ev.RunSeq != wantSeq {
				t.Fatalf("allPub[%d] = (run=%s seq=%d), want (runA seq=%d)", 2+idx, ev.RunID, ev.RunSeq, wantSeq)
			}
		}
	})

	t.Run("stably_sorts_out_of_order_batch_by_tenant_run_seq", func(t *testing.T) {
		ctx := context.Background()
		now := time.Unix(1_700_000_000, 0).UTC()
		runID := mustUUIDv7At(t, now)

		makeRec := func(seq int64) ports.OutboxRecord {
			return ports.OutboxRecord{
				Event: ports.Event{
					EventID:   mustUUIDv7At(t, now.Add(time.Duration(seq)*time.Millisecond)),
					TenantID:  identity.SoloLocalTenantUUID,
					RunID:     runID,
					RunSeq:    seq,
					EventType: "ev",
				},
				Status: ports.OutboxStatusPending,
			}
		}

		store := &stubOutboxStore{
			records: []ports.OutboxRecord{makeRec(3), makeRec(1), makeRec(2)},
		}
		sink := newTestSink(nil)
		pub := newTestPublisher()
		disp := outbox.NewDispatcher(store, pub, outbox.DispatcherConfig{
			Now:  func() time.Time { return now },
			Sink: sink,
		}, discardLogger())

		n, err := disp.FlushOnce(ctx)
		if err != nil || n != 3 {
			t.Fatalf("FlushOnce = (%d, %v), want (3, nil)", n, err)
		}
		for i, ev := range sink.Events() {
			if ev.RunSeq != int64(i+1) {
				t.Fatalf("sink[%d].RunSeq = %d, want %d", i, ev.RunSeq, i+1)
			}
		}
	})
}

func TestDispatcher_ShutdownCancellationNoAttemptBurn(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	db, store := openMigratedStore(t, dbPath)
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close(): %v", err)
		}
	}()

	ctx := context.Background()
	runID := mustUUIDv7At(t, time.Unix(1_700_000_000, 0).UTC())
	res, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     runID,
		EventType: "slow.ev",
		Run:       &ports.RunMutation{Create: true, Status: ports.RunStatusRunning},
	})
	if err != nil {
		t.Fatalf("AtomicEmit: %v", err)
	}

	inDeliver := make(chan struct{})
	sink := newTestSink(func(dCtx context.Context, _ ports.Event) error {
		close(inDeliver)
		<-dCtx.Done()
		return fmt.Errorf("aborted on shutdown: %w", dCtx.Err())
	})
	pub := newTestPublisher()
	disp := outbox.NewDispatcher(store, pub, outbox.DispatcherConfig{
		PollInterval: 5 * time.Second,
		Sink:         sink,
	}, discardLogger())

	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan error, 1)
	go func() {
		runDone <- disp.Run(runCtx)
	}()

	<-inDeliver
	cancel()

	if err := <-runDone; err != nil {
		t.Fatalf("Dispatcher.Run err = %v, want nil on ctx cancel", err)
	}

	var status, lastErr string
	var attempts int64
	if err := db.Reader().QueryRowContext(ctx,
		"SELECT status, attempts, last_error FROM outbox_events WHERE event_id = ?",
		res.Event.EventID,
	).Scan(&status, &attempts, &lastErr); err != nil {
		t.Fatalf("query outbox row: %v", err)
	}
	if status != "PENDING" || attempts != 0 || lastErr != "" {
		t.Fatalf("row after cancel = (status=%s attempts=%d lastErr=%q), want PENDING/0/empty", status, attempts, lastErr)
	}
	if len(pub.Events()) != 0 {
		t.Fatalf("published %d events after cancelled deliver, want 0", len(pub.Events()))
	}
}

func TestDispatcher_ClosedPublisherIgnoredAndConfigClamped(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	store := &stubOutboxStore{
		records: []ports.OutboxRecord{{
			Event: ports.Event{
				EventID:   mustUUIDv7At(t, now),
				TenantID:  identity.SoloLocalTenantUUID,
				RunID:     mustUUIDv7At(t, now.Add(time.Millisecond)),
				RunSeq:    1,
				EventType: "ev.1",
			},
			Status: ports.OutboxStatusPending,
		}},
		hasHotWrite: true,
	}

	pub := newTestPublisher()
	pub.fn = func(_ ports.Event) error {
		return errors.New("event bus closed")
	}

	disp := outbox.NewDispatcher(store, pub, outbox.DispatcherConfig{
		BatchSize:      999,
		BaseRetryDelay: 5 * time.Second,
		MaxRetryDelay:  1 * time.Second,
		JitterRatio:    0.9,
		Now:            func() time.Time { return now },
	}, nil)

	n, err := disp.FlushOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("FlushOnce with closed publisher = (%d, %v), want (1, nil)", n, err)
	}
	if len(store.outcomes) != 1 || store.outcomes[0].Kind != ports.OutcomeDispatched {
		t.Fatalf("outcomes = %+v, want OutcomeDispatched", store.outcomes)
	}

	// Large Attempts must clamp to MaxRetryDelay without integer/shift overflow.
	storeHuge := &stubOutboxStore{
		records: []ports.OutboxRecord{{
			Event: ports.Event{
				EventID:   mustUUIDv7At(t, now),
				TenantID:  identity.SoloLocalTenantUUID,
				RunID:     mustUUIDv7At(t, now.Add(time.Millisecond)),
				RunSeq:    1,
				EventType: "ev.huge",
			},
			Status:   ports.OutboxStatusPending,
			Attempts: 100,
		}},
	}
	sinkErr := newTestSink(func(_ context.Context, _ ports.Event) error {
		return errors.New("transient")
	})
	dispHuge := outbox.NewDispatcher(storeHuge, pub, outbox.DispatcherConfig{
		BaseRetryDelay: 100 * time.Millisecond,
		MaxRetryDelay:  2 * time.Second,
		JitterRatio:    0.5,
		Now:            func() time.Time { return now },
		RandFloat64:    func() float64 { return 0.99 },
		Sink:           sinkErr,
	}, discardLogger())
	n, err = dispHuge.FlushOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("FlushOnce huge attempts = (%d, %v), want (1, nil)", n, err)
	}
	if len(storeHuge.outcomes) != 1 || storeHuge.outcomes[0].Kind != ports.OutcomeRetry {
		t.Fatalf("huge outcomes = %+v, want OutcomeRetry", storeHuge.outcomes)
	}
	if wantMax := now.UnixMicro() + (2 * time.Second).Microseconds(); storeHuge.outcomes[0].NextAttemptAtUs != wantMax {
		t.Fatalf("NextAttemptAtUs = %d, want clamped %d", storeHuge.outcomes[0].NextAttemptAtUs, wantMax)
	}
}

func TestDispatcher_StoreErrorsPropagate(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()

	t.Run("fetch_error_propagates", func(t *testing.T) {
		sentinel := errors.New("fetch boom")
		store := &stubOutboxStore{fetchErr: sentinel}
		pub := newTestPublisher()
		disp := outbox.NewDispatcher(store, pub, outbox.DispatcherConfig{
			Now: func() time.Time { return now },
		}, discardLogger())

		n, err := disp.FlushOnce(ctx)
		if !errors.Is(err, sentinel) {
			t.Fatalf("FlushOnce err = %v, want %v", err, sentinel)
		}
		if n != 0 {
			t.Fatalf("FlushOnce n = %d, want 0 on fetch error", n)
		}
		if len(pub.Events()) != 0 {
			t.Fatalf("published %d events despite fetch error", len(pub.Events()))
		}
	})

	t.Run("apply_error_propagates", func(t *testing.T) {
		sentinel := errors.New("apply boom")
		store := &stubOutboxStore{
			records: []ports.OutboxRecord{{
				Event: ports.Event{
					EventID:   mustUUIDv7At(t, now),
					TenantID:  identity.SoloLocalTenantUUID,
					RunID:     mustUUIDv7At(t, now.Add(time.Millisecond)),
					RunSeq:    1,
					EventType: "ev.apply",
				},
				Status: ports.OutboxStatusPending,
			}},
			applyErr: sentinel,
		}
		pub := newTestPublisher()
		sink := newTestSink(nil)
		disp := outbox.NewDispatcher(store, pub, outbox.DispatcherConfig{
			Now:  func() time.Time { return now },
			Sink: sink,
		}, discardLogger())

		_, err := disp.FlushOnce(ctx)
		if !errors.Is(err, sentinel) {
			t.Fatalf("FlushOnce err = %v, want %v", err, sentinel)
		}
		// Delivery may have happened (pub was called before Apply), but the
		// error must surface so the caller (Run loop / FlushOnce) can react.
	})
}

func TestDispatcher_BaseGreaterThanMaxClampsToMax(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()

	store := &stubOutboxStore{
		records: []ports.OutboxRecord{{
			Event: ports.Event{
				EventID:   mustUUIDv7At(t, now),
				TenantID:  identity.SoloLocalTenantUUID,
				RunID:     mustUUIDv7At(t, now.Add(time.Millisecond)),
				RunSeq:    1,
				EventType: "ev.clamp",
			},
			Status: ports.OutboxStatusPending,
		}},
	}
	sink := newTestSink(func(_ context.Context, _ ports.Event) error {
		return errors.New("transient")
	})
	pub := newTestPublisher()
	disp := outbox.NewDispatcher(store, pub, outbox.DispatcherConfig{
		BaseRetryDelay: 10 * time.Second, // > MaxRetryDelay; must clamp
		MaxRetryDelay:  1 * time.Second,
		JitterRatio:    0,
		Now:            func() time.Time { return now },
		RandFloat64:    func() float64 { return 0.5 },
		Sink:           sink,
	}, discardLogger())

	n, err := disp.FlushOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("FlushOnce = (%d, %v), want (1, nil)", n, err)
	}
	if len(store.outcomes) != 1 || store.outcomes[0].Kind != ports.OutcomeRetry {
		t.Fatalf("outcomes = %+v, want single OutcomeRetry", store.outcomes)
	}
	got := store.outcomes[0].NextAttemptAtUs
	want := now.Add(1 * time.Second).UnixMicro()
	if got != want {
		t.Fatalf("NextAttemptAtUs = %d, want %d (clamped to MaxRetryDelay, not Base)", got, want)
	}
}
