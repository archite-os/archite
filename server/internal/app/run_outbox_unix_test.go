//go:build unix

package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/config"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestAppRun_OutboxSIGKILLRecovery(t *testing.T) {
	const (
		helperEnv = "ARCHITE_APP_OUTBOX_SIGKILL_HELPER"
		dbEnv     = "ARCHITE_APP_OUTBOX_SIGKILL_DB"
		sockEnv   = "ARCHITE_APP_OUTBOX_SIGKILL_SOCK"
		runIDEnv  = "ARCHITE_APP_OUTBOX_SIGKILL_RUN_ID"
		totalEvs  = 5
	)

	logger := obs.New(obs.Config{
		Level:  slog.LevelError,
		Writer: io.Discard,
	})

	if os.Getenv(helperEnv) == "1" {
		dbPath := os.Getenv(dbEnv)
		sockPath := os.Getenv(sockEnv)
		runID, err := identity.ParseBinaryUUID(os.Getenv(runIDEnv))
		if err != nil {
			t.Fatalf("child ParseBinaryUUID: %v", err)
		}

		cfg := config.Config{
			Version:         "v0.1.0-sigkill",
			SocketPath:      sockPath,
			CoreDBPath:      dbPath,
			ShutdownTimeout: 2 * time.Second,
			Outbox: config.OutboxConfig{
				PollInterval:    25 * time.Millisecond,
				PurgeInterval:   time.Second,
				ReplayRetention: ports.MinReplayRetention,
				BatchSize:       10,
			},
		}

		deliverBlocked := make(chan struct{})
		var blockOnce sync.Once
		blockingSink := newRecordingSink(func(deliverCtx context.Context, _ ports.Event) error {
			blockOnce.Do(func() { close(deliverBlocked) })
			<-deliverCtx.Done()
			return deliverCtx.Err()
		})

		readyCh := make(chan Runtime, 1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		runErr := make(chan error, 1)
		go func() {
			runErr <- RunWithOptions(ctx, cfg, logger, Options{
				OutboxSink: blockingSink,
				OnReady:    func(rt Runtime) { readyCh <- rt },
			})
		}()

		var rt Runtime
		select {
		case rt = <-readyCh:
		case err := <-runErr:
			t.Fatalf("child RunWithOptions exited early: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("child timed out waiting for OnReady")
		}

		for i := 1; i <= totalEvs; i++ {
			var runMut *ports.RunMutation
			if i == 1 {
				runMut = &ports.RunMutation{Create: true, Status: ports.RunStatusRunning}
			}
			if _, err := rt.Store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:  identity.SoloLocalTenantUUID,
				RunID:     runID,
				EventType: "crash.step",
				Run:       runMut,
			}); err != nil {
				t.Fatalf("child AtomicEmit %d: %v", i, err)
			}
		}

		select {
		case <-deliverBlocked:
		case <-time.After(3 * time.Second):
			t.Fatal("child timed out waiting for sink to block")
		}

		// Ensure uncheckpointed WAL frames exist before SIGKILL exercises crash recovery.
		walFI, err := os.Stat(dbPath + "-wal")
		if err != nil {
			t.Fatalf("child stat -wal: %v", err)
		}
		if walFI.Size() == 0 {
			t.Fatalf("child -wal is empty before SIGKILL")
		}

		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		t.Fatal("unreachable after SIGKILL")
	}

	root := t.TempDir()
	dbPath := filepath.Join(root, "data", "core.db")
	sockPath := filepath.Join(root, "run", "archite.sock")
	runID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestAppRun_OutboxSIGKILLRecovery$")
	cmd.Env = append(os.Environ(),
		helperEnv+"=1",
		dbEnv+"="+dbPath,
		sockEnv+"="+sockPath,
		runIDEnv+"="+runID.String(),
	)
	out, err := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("expected child process killed by SIGKILL, got err=%v output=%s", err, string(out))
	}
	ws, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("expected SIGKILL wait status, got %v (err=%v, output=%s)", exitErr.Sys(), err, string(out))
	}

	// #5: stale socket and lock file must remain on disk after SIGKILL
	if _, err := os.Stat(sockPath); err != nil {
		t.Fatalf("expected stale socket %s after child SIGKILL: %v", sockPath, err)
	}
	if _, err := os.Stat(sockPath + ".lock"); err != nil {
		t.Fatalf("expected stale .lock %s after child SIGKILL: %v", sockPath+".lock", err)
	}

	// Reopen core.db and stale socket via RunWithOptions; all PENDING rows must recover in strict run_seq order.
	cfg := config.Config{
		Version:         "v0.1.0-recovered",
		SocketPath:      sockPath,
		CoreDBPath:      dbPath,
		ShutdownTimeout: 2 * time.Second,
		Outbox: config.OutboxConfig{
			PollInterval:    25 * time.Millisecond,
			PurgeInterval:   time.Second,
			ReplayRetention: ports.MinReplayRetention,
			BatchSize:       10,
		},
	}

	sink2 := newRecordingSink(nil)
	ready2 := make(chan Runtime, 1)
	ctx2, cancel2 := context.WithCancel(ctx)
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
		t.Fatalf("recovered RunWithOptions exited early: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for recovered OnReady")
	}

	deadline := time.Now().Add(5 * time.Second)
	var health ports.OutboxHealth
	for {
		h, err := rt2.Store.GetOutboxHealth(ctx2, 0)
		if err != nil {
			t.Fatalf("GetOutboxHealth: %v", err)
		}
		if len(sink2.Events()) >= totalEvs && h.PendingCount == 0 {
			health = h
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for recovered delivery commit (sink=%d pending=%d, want %d/0)", len(sink2.Events()), h.PendingCount, totalEvs)
		}
		select {
		case <-sink2.notifyC:
		case <-time.After(10 * time.Millisecond):
		}
	}

	got := sink2.Events()
	if len(got) != totalEvs {
		t.Fatalf("recovered %d events, want %d", len(got), totalEvs)
	}
	for i := 0; i < totalEvs; i++ {
		wantSeq := int64(i + 1)
		if got[i].RunID != runID || got[i].RunSeq != wantSeq {
			t.Fatalf("recovered[%d] = (run=%s seq=%d), want (run=%s seq=%d)", i, got[i].RunID, got[i].RunSeq, runID, wantSeq)
		}
	}

	if health.PendingCount != 0 || health.QuarantinedCount != 0 {
		t.Fatalf("health after SIGKILL recovery = %+v, want Pending=0 Quarantined=0", health)
	}

	replay, err := rt2.Store.ReplayAfter(ctx2, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		AfterRunSeq: 0,
		Limit:       10,
	})
	if err != nil || len(replay) != totalEvs {
		t.Fatalf("ReplayAfter after SIGKILL recovery = (%d events, %v), want %d", len(replay), err, totalEvs)
	}
	// #6: verify contiguous RunSeq in replay (not just count).
	for i := 0; i < totalEvs; i++ {
		if replay[i].RunSeq != int64(i+1) {
			t.Fatalf("replay[%d].RunSeq = %d, want %d", i, replay[i].RunSeq, i+1)
		}
	}

	// #7: AtomicEmit post-recovery confirms the recovered DB handle is
	// writable end-to-end (not half-initialized or closed).
	extraRunID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7 extra: %v", err)
	}
	if _, err := rt2.Store.AtomicEmit(ctx2, ports.AtomicEmitParams{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     extraRunID,
		EventType: "post.recovery",
		Run:       &ports.RunMutation{Create: true, Status: ports.RunStatusRunning},
	}); err != nil {
		t.Fatalf("post-recovery AtomicEmit: %v", err)
	}

	cancel2()
	waitRunErr(t, runErr2)

	// #3: explicit DISPATCHED verification via a fresh DB handle. Safe here
	// because RunWithOptions has fully exited and closed its pools; no
	// concurrent writer contention.
	verifyDB, err := sqlite.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("open verification DB: %v", err)
	}
	defer func() {
		if err := verifyDB.Close(); err != nil {
			t.Errorf("verifyDB.Close(): %v", err)
		}
	}()

	var dispatchedCount int
	if err := verifyDB.Reader().QueryRowContext(context.Background(),
		"SELECT COUNT(*) FROM outbox_events WHERE status = 'DISPATCHED'").Scan(&dispatchedCount); err != nil {
		t.Fatalf("count DISPATCHED outbox rows: %v", err)
	}
	if dispatchedCount < totalEvs {
		t.Fatalf("DISPATCHED count = %d, want >= %d (all original 5 events must be DISPATCHED)", dispatchedCount, totalEvs)
	}
}
