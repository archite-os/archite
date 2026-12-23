package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/archite-os/archite/server/internal/config"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
)

type recordingSink struct {
	mu      sync.Mutex
	fn      func(ctx context.Context, ev ports.Event) error
	events  []ports.Event
	notifyC chan struct{}
}

func newRecordingSink(fn func(ctx context.Context, ev ports.Event) error) *recordingSink {
	return &recordingSink{
		fn:      fn,
		notifyC: make(chan struct{}, 32),
	}
}

func (s *recordingSink) Deliver(ctx context.Context, ev ports.Event) error {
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

func (s *recordingSink) Events() []ports.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ports.Event, len(s.events))
	copy(out, s.events)
	return out
}

func TestRunWithOptions_RejectsInvalidOutboxConfig(t *testing.T) {
	baseCfg := func(t *testing.T) (config.Config, string, string) {
		t.Helper()
		root := t.TempDir()
		sockDir := filepath.Join(root, "sock")
		dbPath := filepath.Join(root, "db", "core.db")
		return config.Config{
			Version:         "dev",
			SocketPath:      filepath.Join(sockDir, "dev.sock"),
			CoreDBPath:      dbPath,
			ShutdownTimeout: time.Second,
		}, sockDir, dbPath
	}

	cases := []struct {
		name   string
		mutate func(*config.OutboxConfig)
	}{
		{
			name:   "replay_retention_below_min",
			mutate: func(c *config.OutboxConfig) { c.ReplayRetention = 4 * time.Minute },
		},
		{
			name:   "negative_replay_retention",
			mutate: func(c *config.OutboxConfig) { c.ReplayRetention = -time.Second },
		},
		{
			name:   "negative_poll_interval",
			mutate: func(c *config.OutboxConfig) { c.PollInterval = -time.Millisecond },
		},
		{
			name:   "negative_purge_interval",
			mutate: func(c *config.OutboxConfig) { c.PurgeInterval = -time.Millisecond },
		},
		{
			name:   "negative_dispatched_retention",
			mutate: func(c *config.OutboxConfig) { c.OutboxDispatchedRetention = -time.Millisecond },
		},
		{
			name:   "negative_max_pending",
			mutate: func(c *config.OutboxConfig) { c.MaxPending = -1 },
		},
		{
			name:   "negative_batch_size",
			mutate: func(c *config.OutboxConfig) { c.BatchSize = -1 },
		},
		{
			name:   "negative_retry_base",
			mutate: func(c *config.OutboxConfig) { c.RetryBase = -time.Millisecond },
		},
		{
			name:   "negative_retry_max",
			mutate: func(c *config.OutboxConfig) { c.RetryMax = -time.Millisecond },
		},
		{
			name:   "negative_eventbus_buffer_size",
			mutate: func(c *config.OutboxConfig) { c.EventBusBufferSize = -1 },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, sockDir, dbPath := baseCfg(t)
			tc.mutate(&cfg.Outbox)

			err := RunWithOptions(t.Context(), cfg, nil, Options{})
			if !errors.Is(err, ports.ErrInvalidInput) {
				t.Fatalf("RunWithOptions err = %v, want ErrInvalidInput", err)
			}
			if _, statErr := os.Stat(dbPath); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("dbPath %s created despite invalid config (stat err=%v)", dbPath, statErr)
			}
			if _, statErr := os.Stat(filepath.Dir(dbPath)); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("db parent dir %s created despite invalid config (stat err=%v)", filepath.Dir(dbPath), statErr)
			}
			if _, statErr := os.Stat(sockDir); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("sockDir %s created despite invalid config (stat err=%v)", sockDir, statErr)
			}
		})
	}
}

func TestAppRun_OutboxRestartRecovery(t *testing.T) {
	logger := obs.New(obs.Config{
		Level:  slog.LevelError,
		Writer: io.Discard,
	})

	t.Run("live_emit_subscribe_and_graceful_stop", func(t *testing.T) {
		root := t.TempDir()
		cfg := config.Config{
			Version:         "v0.1.0-test",
			SocketPath:      filepath.Join(root, "run", "archite.sock"),
			CoreDBPath:      filepath.Join(root, "data", "core.db"),
			ShutdownTimeout: 2 * time.Second,
			Outbox: config.OutboxConfig{
				PollInterval:       50 * time.Millisecond,
				PurgeInterval:      time.Second,
				ReplayRetention:    ports.MinReplayRetention,
				BatchSize:          10,
				EventBusBufferSize: 16,
			},
		}

		readyCh := make(chan Runtime, 1)
		ctx, cancel := context.WithCancel(t.Context())
		runErr := make(chan error, 1)
		go func() {
			runErr <- RunWithOptions(ctx, cfg, logger, Options{
				OnReady: func(rt Runtime) {
					readyCh <- rt
				},
			})
		}()
		t.Cleanup(func() {
			cancel()
		})

		var rt Runtime
		select {
		case rt = <-readyCh:
		case err := <-runErr:
			t.Fatalf("RunWithOptions exited early: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for OnReady")
		}

		sub, err := rt.Bus.SubscribeAll()
		if err != nil {
			t.Fatalf("SubscribeAll: %v", err)
		}
		defer sub.Close()

		runID, err := identity.NewUUIDv7()
		if err != nil {
			t.Fatalf("NewUUIDv7: %v", err)
		}

		const total = 4
		for i := 1; i <= total; i++ {
			var runMut *ports.RunMutation
			if i == 1 {
				runMut = &ports.RunMutation{Create: true, Status: ports.RunStatusRunning}
			}
			if _, err := rt.Store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:  identity.SoloLocalTenantUUID,
				RunID:     runID,
				EventType: "step.ok",
				Run:       runMut,
			}); err != nil {
				t.Fatalf("AtomicEmit %d: %v", i, err)
			}
		}

		for wantSeq := int64(1); wantSeq <= total; wantSeq++ {
			select {
			case ev, ok := <-sub.Events():
				if !ok {
					t.Fatalf("subscription closed early at seq %d", wantSeq)
				}
				if ev.RunID != runID || ev.RunSeq != wantSeq {
					t.Fatalf("got event (run=%s seq=%d), want (run=%s seq=%d)", ev.RunID, ev.RunSeq, runID, wantSeq)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("timed out waiting for bus event seq %d", wantSeq)
			}
		}

		sub.Close()
		cancel()
		waitRunErr(t, runErr)
	})

	t.Run("reopen_delivers_pending_events_in_run_seq_order", func(t *testing.T) {
		root := t.TempDir()
		cfg := config.Config{
			Version:         "v0.1.0-test",
			SocketPath:      filepath.Join(root, "run", "archite.sock"),
			CoreDBPath:      filepath.Join(root, "data", "core.db"),
			ShutdownTimeout: 2 * time.Second,
			Outbox: config.OutboxConfig{
				PollInterval:    25 * time.Millisecond,
				PurgeInterval:   time.Second,
				ReplayRetention: ports.MinReplayRetention,
				BatchSize:       8,
			},
		}

		runID, err := identity.NewUUIDv7()
		if err != nil {
			t.Fatalf("NewUUIDv7: %v", err)
		}

		// Boot 1: deliver seq=1, then block inside Deliver on seq>=2 so seqs 2..4 remain PENDING at shutdown.
		blockedOn2 := make(chan struct{})
		var blockOnce sync.Once
		sink1 := newRecordingSink(func(deliverCtx context.Context, ev ports.Event) error {
			if ev.RunSeq >= 2 {
				blockOnce.Do(func() { close(blockedOn2) })
				<-deliverCtx.Done()
				return deliverCtx.Err()
			}
			return nil
		})

		ready1 := make(chan Runtime, 1)
		ctx1, cancel1 := context.WithCancel(t.Context())
		runErr1 := make(chan error, 1)
		go func() {
			runErr1 <- RunWithOptions(ctx1, cfg, logger, Options{
				OutboxSink: sink1,
				OnReady:    func(rt Runtime) { ready1 <- rt },
			})
		}()

		var rt1 Runtime
		select {
		case rt1 = <-ready1:
		case err := <-runErr1:
			t.Fatalf("Boot 1 exited early: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for Boot 1 OnReady")
		}

		if _, err := rt1.Store.AtomicEmit(ctx1, ports.AtomicEmitParams{
			TenantID:  identity.SoloLocalTenantUUID,
			RunID:     runID,
			EventType: "ev.1",
			Run:       &ports.RunMutation{Create: true, Status: ports.RunStatusRunning},
		}); err != nil {
			t.Fatalf("AtomicEmit 1: %v", err)
		}

		// Wait until seq=1 is committed DISPATCHED before emitting seqs 2..4.
		deadline := time.Now().Add(3 * time.Second)
		for {
			h, err := rt1.Store.GetOutboxHealth(ctx1, 0)
			if err != nil {
				t.Fatalf("GetOutboxHealth: %v", err)
			}
			if len(sink1.Events()) == 1 && h.PendingCount == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for seq=1 dispatch commit (sink=%d pending=%d)", len(sink1.Events()), h.PendingCount)
			}
			time.Sleep(5 * time.Millisecond)
		}

		for i := 2; i <= 4; i++ {
			if _, err := rt1.Store.AtomicEmit(ctx1, ports.AtomicEmitParams{
				TenantID:  identity.SoloLocalTenantUUID,
				RunID:     runID,
				EventType: "ev.next",
			}); err != nil {
				t.Fatalf("AtomicEmit %d: %v", i, err)
			}
		}

		select {
		case <-blockedOn2:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for Boot 1 dispatcher to block on seq=2")
		}

		cancel1()
		waitRunErr(t, runErr1)

		// Boot 2: reopen same core.db; remaining PENDING seqs 2..4 must deliver in strict order.
		sink2 := newRecordingSink(nil)
		ready2 := make(chan Runtime, 1)
		ctx2, cancel2 := context.WithCancel(t.Context())
		runErr2 := make(chan error, 1)
		go func() {
			runErr2 <- RunWithOptions(ctx2, cfg, logger, Options{
				OutboxSink: sink2,
				OnReady:    func(rt Runtime) { ready2 <- rt },
			})
		}()
		t.Cleanup(func() {
			cancel2()
		})

		var rt2 Runtime
		select {
		case rt2 = <-ready2:
		case err := <-runErr2:
			t.Fatalf("Boot 2 exited early: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for Boot 2 OnReady")
		}

		deadline2 := time.Now().Add(3 * time.Second)
		var health2 ports.OutboxHealth
		for {
			h, err := rt2.Store.GetOutboxHealth(ctx2, 0)
			if err != nil {
				t.Fatalf("Boot 2 GetOutboxHealth: %v", err)
			}
			if len(sink2.Events()) >= 3 && h.PendingCount == 0 {
				health2 = h
				break
			}
			if time.Now().After(deadline2) {
				t.Fatalf("timed out waiting for Boot 2 delivery commit (sink=%d pending=%d)", len(sink2.Events()), h.PendingCount)
			}
			select {
			case <-sink2.notifyC:
			case <-time.After(10 * time.Millisecond):
			}
		}

		got2 := sink2.Events()
		if len(got2) != 3 {
			t.Fatalf("Boot 2 delivered %d events, want 3", len(got2))
		}
		for i, wantSeq := range []int64{2, 3, 4} {
			if got2[i].RunSeq != wantSeq {
				t.Fatalf("Boot 2 event[%d].RunSeq = %d, want %d", i, got2[i].RunSeq, wantSeq)
			}
		}

		if health2.PendingCount != 0 || health2.QuarantinedCount != 0 {
			t.Fatalf("Boot 2 health = %+v, want Pending=0 Quarantined=0", health2)
		}

		replay, err := rt2.Store.ReplayAfter(ctx2, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			AfterRunSeq: 0,
			Limit:       10,
		})
		if err != nil || len(replay) != 4 {
			t.Fatalf("Boot 2 ReplayAfter = (%d events, %v), want 4", len(replay), err)
		}
		for i := 0; i < len(replay); i++ {
			if replay[i].RunSeq != int64(i+1) {
				t.Fatalf("Boot 2 replay[%d].RunSeq = %d, want %d", i, replay[i].RunSeq, i+1)
			}
		}

		cancel2()
		waitRunErr(t, runErr2)
	})
}

func TestRunWithOptions_ZeroOutboxConfigUsesDefaults(t *testing.T) {
	logger := obs.New(obs.Config{
		Level:  slog.LevelError,
		Writer: io.Discard,
	})

	root := t.TempDir()
	cfg := config.Config{
		Version:         "dev",
		SocketPath:      filepath.Join(root, "run", "archite.sock"),
		CoreDBPath:      filepath.Join(root, "data", "core.db"),
		ShutdownTimeout: 2 * time.Second,
		// All OutboxConfig fields left at 0 -> must fall back to defaults,
		// not fail as invalid (validateOutboxConfig only rejects negative values).
		Outbox: config.OutboxConfig{
			PollInterval:              0,
			PurgeInterval:             0,
			OutboxDispatchedRetention: 0,
			ReplayRetention:           0,
			MaxPending:                0,
			BatchSize:                 0,
			RetryBase:                 0,
			RetryMax:                  0,
			EventBusBufferSize:        0,
		},
	}

	readyCh := make(chan Runtime, 1)
	ctx, cancel := context.WithCancel(t.Context())
	runErr := make(chan error, 1)
	go func() {
		runErr <- RunWithOptions(ctx, cfg, logger, Options{
			OnReady: func(rt Runtime) { readyCh <- rt },
		})
	}()
	t.Cleanup(func() { cancel() })

	select {
	case <-readyCh:
		// Reached Ready: all zero-valued config fields accepted and defaults applied.
	case err := <-runErr:
		t.Fatalf("RunWithOptions exited early with zero outbox config: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for OnReady with zero outbox config")
	}

	cancel()
	waitRunErr(t, runErr)
}
