//go:build unix

package sqlite

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestInvariant_WALCrashRecovery(t *testing.T) {
	const (
		helperEnv    = "ARCHITE_WAL_CRASH_HELPER"
		dbPathEnv    = "ARCHITE_WAL_CRASH_DB_PATH"
		crashRunSeq  = 4242
		crashNodeSeq = 4243
	)

	crashRunID := makeOrderedUUIDv7(t, crashRunSeq)
	crashNodeID := makeOrderedUUIDv7(t, crashNodeSeq)

	if os.Getenv(helperEnv) == "1" {
		dbPath := os.Getenv(dbPathEnv)
		if dbPath == "" {
			t.Fatal("missing ARCHITE_WAL_CRASH_DB_PATH")
		}
		ctx := context.Background()
		db, err := Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("child Open: %v", err)
		}
		// Intentionally do NOT call db.Close() before SIGKILL so WAL frames are uncheckpointed.
		if err := applyTestSchemaAndSeeds(ctx, db); err != nil {
			t.Fatalf("child applyTestSchemaAndSeeds: %v", err)
		}
		store := NewControlPlaneStore(db)
		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       crashRunID,
			Status:      ports.RunStatusRunning,
			NextRunSeq:  7,
			CreatedAtUs: 123456,
			UpdatedAtUs: 123456,
		}); err != nil {
			t.Fatalf("child CreateRun: %v", err)
		}
		if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
			TenantID:          identity.SoloLocalTenantUUID,
			RunID:             crashRunID,
			NodeID:            crashNodeID,
			State:             ports.NodeStateRunning,
			LastAppliedRunSeq: 6,
			InfraRetries:      1,
			CreatedAtUs:       123500,
			UpdatedAtUs:       123600,
		}); err != nil {
			t.Fatalf("child UpsertNode: %v", err)
		}

		// Verify WAL is present and populated so the crash actually exercises
		// uncheckpointed WAL recovery. If it isn't, the test would silently
		// pass on a system that already checkpointed everything.
		walPath := dbPath + "-wal"
		walFI, err := os.Stat(walPath)
		if err != nil {
			t.Fatalf("child: -wal missing before SIGKILL (WAL not active): %v", err)
		}
		if walFI.Size() == 0 {
			t.Fatalf("child: -wal is empty (%d bytes); WAL writes not flushed", walFI.Size())
		}

		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		t.Fatal("unreachable after SIGKILL")
	}

	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestInvariant_WALCrashRecovery$")
	cmd.Env = append(os.Environ(),
		helperEnv+"=1",
		dbPathEnv+"="+dbPath,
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

	// Reopen core.db in parent and verify committed WAL data survived crash recovery.
	reopened, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("parent reopen %q: %v", dbPath, err)
	}
	t.Cleanup(func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("reopened.Close(): %v", err)
		}
	})

	store := NewControlPlaneStore(reopened)
	run, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, crashRunID)
	if err != nil {
		t.Fatalf("parent GetRun after WAL crash recovery: %v", err)
	}
	if run.Status != ports.RunStatusRunning || run.NextRunSeq != 7 || run.CreatedAtUs != 123456 {
		t.Fatalf("recovered run mismatch: %+v", run)
	}

	nodes, err := store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, crashRunID)
	if err != nil {
		t.Fatalf("parent ListNodesByRun after WAL crash recovery: %v", err)
	}
	if len(nodes) != 1 {
		t.Fatalf("recovered node count = %d, want 1", len(nodes))
	}
	if nodes[0].NodeID != crashNodeID || nodes[0].State != ports.NodeStateRunning ||
		nodes[0].LastAppliedRunSeq != 6 || nodes[0].InfraRetries != 1 ||
		nodes[0].CreatedAtUs != 123500 || nodes[0].UpdatedAtUs != 123600 {
		t.Fatalf("recovered node mismatch: %+v", nodes[0])
	}
}
