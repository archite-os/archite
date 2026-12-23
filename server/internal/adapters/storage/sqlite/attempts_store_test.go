package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestAttemptsStore_CRUDRecoveryAndConstraints(t *testing.T) {
	db, store := openOutboxTestStore(t)
	ctx := context.Background()

	runID := mustUUIDv7(t, 2001)
	nodeID := mustUUIDv7(t, 2002)
	attempt1 := mustUUIDv7(t, 2003)
	attempt2 := mustUUIDv7(t, 2004)

	if _, err := store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID,
		ScopeID:          "repo/exec",
		Objective:        "run task",
		AdapterID:        "claude-code-cli",
		RepoPath:         "/tmp/repo",
		BaseRef:          "HEAD",
		OccurredAtUs:     1000,
		ServerEventBytes: []byte("init"),
	}); err != nil {
		t.Fatalf("CreateRunSummary: %v", err)
	}
	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		NodeID:      nodeID,
		State:       ports.NodeStateRunning,
		CreatedAtUs: 1000,
	}); err != nil {
		t.Fatalf("UpsertNode: %v", err)
	}

	// ExecutionRunStore: SetRunBaseSHA, ListQueuedDispatchableRuns, ListOrphanedRunningRuns.
	if err := store.SetRunBaseSHA(ctx, identity.SoloLocalTenantUUID, runID, "deadbeef1234", 1500); err != nil {
		t.Fatalf("SetRunBaseSHA: %v", err)
	}
	sum, err := store.GetRunSummary(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("GetRunSummary: %v", err)
	}
	if sum.AdapterID != "claude-code-cli" || sum.RepoPath != "/tmp/repo" || sum.BaseRef != "HEAD" || sum.BaseSHA != "deadbeef1234" {
		t.Fatalf("unexpected execution target fields in RunSummary: %+v", sum)
	}

	queued, err := store.ListQueuedDispatchableRuns(ctx)
	if err != nil {
		t.Fatalf("ListQueuedDispatchableRuns: %v", err)
	}
	if len(queued) != 1 || queued[0].RunID != runID {
		t.Fatalf("ListQueuedDispatchableRuns = %+v, want [%s]", queued, runID)
	}

	// CreateAttempt + GetAttempt + ListOrphanedRunningAttempts.
	a1, err := store.CreateAttempt(ctx, ports.CreateAttemptParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        runID,
		NodeID:       nodeID,
		AttemptID:    attempt1,
		WorktreePath: "/tmp/ws/1",
		StartedAtUs:  2000,
	})
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	if a1.State != ports.AttemptStateRunning || a1.ExitCode != nil || a1.EndedAtUs != 0 {
		t.Fatalf("unexpected created attempt: %+v", a1)
	}

	got, err := store.GetAttempt(ctx, identity.SoloLocalTenantUUID, runID, nodeID, attempt1)
	if err != nil || got != a1 {
		t.Fatalf("GetAttempt = (%+v, %v), want %+v", got, err, a1)
	}

	orphans, err := store.ListOrphanedRunningAttempts(ctx)
	if err != nil || len(orphans) != 1 || orphans[0].AttemptID != attempt1 {
		t.Fatalf("ListOrphanedRunningAttempts = (%+v, %v), want [%s]", orphans, err, attempt1)
	}

	runningForRun, err := store.ListRunningAttemptsByRun(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil || len(runningForRun) != 1 || runningForRun[0].AttemptID != attempt1 {
		t.Fatalf("ListRunningAttemptsByRun = (%+v, %v), want [%s]", runningForRun, err, attempt1)
	}

	// FinishAttempt transitions RUNNING -> COMPLETED and rejects duplicate finish with ErrConflict.
	exitZero := int32(0)
	finished, err := store.FinishAttempt(ctx, ports.FinishAttemptParams{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     runID,
		NodeID:    nodeID,
		AttemptID: attempt1,
		State:     ports.AttemptStateCompleted,
		ExitCode:  &exitZero,
		EndedAtUs: 3000,
	})
	if err != nil {
		t.Fatalf("FinishAttempt: %v", err)
	}
	if finished.State != ports.AttemptStateCompleted || finished.ExitCode == nil || *finished.ExitCode != 0 || finished.EndedAtUs != 3000 {
		t.Fatalf("unexpected finished attempt: %+v", finished)
	}

	if _, err := store.FinishAttempt(ctx, ports.FinishAttemptParams{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     runID,
		NodeID:    nodeID,
		AttemptID: attempt1,
		State:     ports.AttemptStateFailed,
		EndedAtUs: 4000,
	}); !errors.Is(err, ports.ErrConflict) {
		t.Fatalf("second FinishAttempt err = %v, want ErrConflict", err)
	}

	// Create second attempt + verify ListAttemptsByRun order and cross-tenant isolation.
	if _, err := store.CreateAttempt(ctx, ports.CreateAttemptParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        runID,
		NodeID:       nodeID,
		AttemptID:    attempt2,
		WorktreePath: "/tmp/ws/2",
		StartedAtUs:  4000,
	}); err != nil {
		t.Fatalf("CreateAttempt 2: %v", err)
	}
	attempts, err := store.ListAttemptsByRun(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil || len(attempts) != 2 || attempts[0].AttemptID != attempt1 || attempts[1].AttemptID != attempt2 {
		t.Fatalf("ListAttemptsByRun = (%+v, %v)", attempts, err)
	}
	if _, err := store.GetAttempt(ctx, identity.PlatformTenantUUID, runID, nodeID, attempt1); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("cross-tenant GetAttempt err = %v, want ErrNotFound", err)
	}

	// ON DELETE RESTRICT prevents deleting node while attempts exist.
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "DELETE FROM nodes WHERE tenant_id = ? AND run_id = ? AND node_id = ?", identity.SoloLocalTenantUUID, runID, nodeID)
		return err
	}); err == nil {
		t.Fatal("deleting node with attempts unexpectedly succeeded")
	}

	// STRICT & CHECK constraints reject bad attempt_id blob lengths/text and invalid node kind.
	for _, tc := range []struct {
		name string
		sql  string
		args []any
	}{
		{
			name: "attempt_id_15_bytes",
			sql:  "INSERT INTO attempts (tenant_id, run_id, node_id, attempt_id, state, started_at_us) VALUES (?, ?, ?, ?, 'RUNNING', 1)",
			args: []any{identity.SoloLocalTenantUUID, runID, nodeID, make([]byte, 15)},
		},
		{
			name: "attempt_id_text",
			sql:  "INSERT INTO attempts (tenant_id, run_id, node_id, attempt_id, state, started_at_us) VALUES (?, ?, ?, ?, 'RUNNING', 1)",
			args: []any{identity.SoloLocalTenantUUID, runID, nodeID, attempt1.String()},
		},
		{
			name: "node_invalid_kind",
			sql:  "INSERT INTO nodes (tenant_id, run_id, node_id, state, kind, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 'BOGUS', 1, 1)",
			args: []any{identity.SoloLocalTenantUUID, runID, mustUUIDv7(t, 2099)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
				_, execErr := tx.ExecContext(ctx, tc.sql, tc.args...)
				return execErr
			}); err == nil {
				t.Fatalf("%s: expected CHECK/STRICT error, got nil", tc.name)
			}
		})
	}
}
