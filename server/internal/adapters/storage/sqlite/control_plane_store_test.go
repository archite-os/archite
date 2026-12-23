package sqlite

import (
	"context"
	"database/sql"
	"embed"
	"encoding/binary"
	"errors"
	"io/fs"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

//go:embed migrations/*.sql
var testMigrationsFS embed.FS

func openMigratedStore(t *testing.T) (*DB, *ControlPlaneStore) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	db := openAndInitDB(t, dbPath)
	return db, NewControlPlaneStore(db)
}

func openAndInitDB(t *testing.T, dbPath string) *DB {
	t.Helper()
	ctx := context.Background()
	db, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open(%q): %v", dbPath, err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close(): %v", err)
		}
	})

	if err := applyTestSchemaAndSeeds(ctx, db); err != nil {
		t.Fatalf("applyTestSchemaAndSeeds: %v", err)
	}
	return db
}

func applyTestSchemaAndSeeds(ctx context.Context, db *DB) error {
	entries, err := fs.ReadDir(testMigrationsFS, "migrations")
	if err != nil {
		return err
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name() < entries[j].Name()
	})
	return db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			raw, err := fs.ReadFile(testMigrationsFS, "migrations/"+entry.Name())
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, string(raw)); err != nil {
				return err
			}
		}
		nowUs := time.Now().UTC().UnixMicro()
		seeds := []struct {
			id       identity.TenantID
			slug     string
			isSystem int
		}{
			{id: identity.PlatformTenantUUID, slug: "platform", isSystem: 1},
			{id: identity.SoloLocalTenantUUID, slug: "solo-local", isSystem: 0},
		}
		for _, s := range seeds {
			if _, err := tx.ExecContext(
				ctx,
				`INSERT INTO tenants (tenant_id, slug, status, is_system, next_revocation_seq, created_at_us)
				 VALUES (?, ?, 'active', ?, 1, ?)
				 ON CONFLICT(tenant_id) DO NOTHING`,
				s.id,
				s.slug,
				s.isSystem,
				nowUs,
			); err != nil {
				return err
			}
		}
		return nil
	})
}

func makeOrderedUUIDv7(t *testing.T, seq uint64) identity.BinaryUUID {
	t.Helper()
	var b [16]byte
	b[0] = 0x01
	b[1] = 0x96
	b[2] = 0x5f
	b[3] = 0x2e
	b[6] = 0x70
	b[8] = 0x80
	binary.BigEndian.PutUint64(b[8:16], seq)
	b[8] = (b[8] & 0x3f) | 0x80

	u, err := identity.BinaryUUIDFromBytes(b[:])
	if err != nil {
		t.Fatalf("BinaryUUIDFromBytes(%d): %v", seq, err)
	}
	return u
}

func makeTenantID(t *testing.T, seq uint64) identity.TenantID {
	t.Helper()
	u := makeOrderedUUIDv7(t, seq)
	tid, err := identity.TenantIDFromBytes(u[:])
	if err != nil {
		t.Fatalf("TenantIDFromBytes(%d): %v", seq, err)
	}
	return tid
}

func TestControlPlaneStore_CRUDRoundtrip(t *testing.T) {
	_, store := openMigratedStore(t)
	ctx := context.Background()

	run1 := makeOrderedUUIDv7(t, 1)
	created, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    run1,
	})
	if err != nil {
		t.Fatalf("CreateRun defaults: %v", err)
	}
	if created.TenantID != identity.SoloLocalTenantUUID || created.RunID != run1 {
		t.Fatalf("CreateRun IDs mismatch: got %+v", created)
	}
	if created.Status != ports.RunStatusPending {
		t.Fatalf("CreateRun default status = %q, want %q", created.Status, ports.RunStatusPending)
	}
	if created.NextRunSeq != 1 {
		t.Fatalf("CreateRun default next_run_seq = %d, want 1", created.NextRunSeq)
	}
	if created.CreatedAtUs <= 0 || created.UpdatedAtUs != created.CreatedAtUs {
		t.Fatalf("CreateRun timestamps = (%d, %d), want >0 and equal", created.CreatedAtUs, created.UpdatedAtUs)
	}

	got, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, run1)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if got != created {
		t.Fatalf("GetRun = %+v, want %+v", got, created)
	}

	// Duplicate CreateRun must fail with ErrConflict.
	_, err = store.CreateRun(ctx, ports.CreateRunParams{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    run1,
	})
	if !errors.Is(err, ports.ErrConflict) {
		t.Fatalf("duplicate CreateRun err = %v, want ErrConflict", err)
	}

	// Missing parent tenant must fail with ErrNotFound (FK violation).
	unknownTenant := makeTenantID(t, 9999)
	_, err = store.CreateRun(ctx, ports.CreateRunParams{
		TenantID: unknownTenant,
		RunID:    makeOrderedUUIDv7(t, 2),
	})
	if !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("CreateRun unknown tenant err = %v, want ErrNotFound", err)
	}

	// CAS UpdateRunStatus: mismatch returns ErrConflict without mutating row.
	wrongExpected := ports.RunStatusRunning
	_, err = store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{
		TenantID:       identity.SoloLocalTenantUUID,
		RunID:          run1,
		Status:         ports.RunStatusCompleted,
		ExpectedStatus: &wrongExpected,
		UpdatedAtUs:    created.UpdatedAtUs + 50,
	})
	if !errors.Is(err, ports.ErrConflict) {
		t.Fatalf("CAS mismatch err = %v, want ErrConflict", err)
	}
	unchanged, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, run1)
	if err != nil {
		t.Fatalf("GetRun after failed CAS: %v", err)
	}
	if unchanged != created {
		t.Fatalf("run mutated on failed CAS: got %+v, want %+v", unchanged, created)
	}

	// CAS UpdateRunStatus: matching expected status succeeds (pending -> running).
	expectedPending := ports.RunStatusPending
	updated, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{
		TenantID:       identity.SoloLocalTenantUUID,
		RunID:          run1,
		Status:         ports.RunStatusRunning,
		ExpectedStatus: &expectedPending,
		UpdatedAtUs:    created.UpdatedAtUs + 100,
	})
	if err != nil {
		t.Fatalf("CAS UpdateRunStatus pending->running: %v", err)
	}
	if updated.Status != ports.RunStatusRunning || updated.UpdatedAtUs != created.UpdatedAtUs+100 {
		t.Fatalf("updated run = %+v", updated)
	}

	// CAS UpdateRunStatus: intermediate state transition (running -> completed) must succeed
	// when ExpectedStatus matches the current intermediate state.
	runningStatus := ports.RunStatusRunning
	completedCAS, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{
		TenantID:       identity.SoloLocalTenantUUID,
		RunID:          run1,
		Status:         ports.RunStatusCompleted,
		ExpectedStatus: &runningStatus,
		UpdatedAtUs:    updated.UpdatedAtUs + 100,
	})
	if err != nil {
		t.Fatalf("CAS UpdateRunStatus running->completed: %v", err)
	}
	if completedCAS.Status != ports.RunStatusCompleted {
		t.Fatalf("completedCAS.Status = %q, want completed", completedCAS.Status)
	}

	// CAS UpdateRunStatus: expected=completed but status is already completed
	// (matching ExpectedStatus on same-status transition) — verify behavior.
	// Following call sets same status unconditionally to sanity-check Unconditional path.
	completed, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    run1,
		Status:   ports.RunStatusCompleted,
	})
	if err != nil {
		t.Fatalf("unconditional UpdateRunStatus: %v", err)
	}
	if completed.Status != ports.RunStatusCompleted || completed.UpdatedAtUs <= 0 {
		t.Fatalf("completed run = %+v", completed)
	}

	// Missing run UpdateRunStatus (both with and without ExpectedStatus) -> ErrNotFound.
	missingRun := makeOrderedUUIDv7(t, 404)
	if _, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    missingRun,
		Status:   ports.RunStatusRunning,
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("UpdateRunStatus missing run err = %v, want ErrNotFound", err)
	}
	if _, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{
		TenantID:       identity.SoloLocalTenantUUID,
		RunID:          missingRun,
		Status:         ports.RunStatusRunning,
		ExpectedStatus: &expectedPending,
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("CAS UpdateRunStatus missing run err = %v, want ErrNotFound", err)
	}

	// Empty ListNodesByRun returns non-nil empty slice and nil error.
	emptyNodes, err := store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, run1)
	if err != nil {
		t.Fatalf("ListNodesByRun empty: %v", err)
	}
	if emptyNodes == nil || len(emptyNodes) != 0 {
		t.Fatalf("ListNodesByRun empty = %#v, want non-nil empty slice", emptyNodes)
	}

	// UpsertNode missing run -> ErrNotFound (FK violation).
	nodeA := makeOrderedUUIDv7(t, 10)
	nodeB := makeOrderedUUIDv7(t, 20)
	nodeC := makeOrderedUUIDv7(t, 30)
	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    missingRun,
		NodeID:   nodeA,
		State:    ports.NodeStatePending,
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("UpsertNode missing run err = %v, want ErrNotFound", err)
	}

	// UpsertNode insert and conflict update preserves created_at_us.
	nA, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID:          identity.SoloLocalTenantUUID,
		RunID:             run1,
		NodeID:            nodeA,
		State:             ports.NodeStatePending,
		LastAppliedRunSeq: 1,
		InfraRetries:      0,
		CreatedAtUs:       1000,
		UpdatedAtUs:       1000,
	})
	if err != nil {
		t.Fatalf("UpsertNode insert A: %v", err)
	}
	nAUpdated, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID:          identity.SoloLocalTenantUUID,
		RunID:             run1,
		NodeID:            nodeA,
		State:             ports.NodeStateCompleted,
		LastAppliedRunSeq: 3,
		InfraRetries:      2,
		CreatedAtUs:       9999, // must NOT overwrite original created_at_us=1000
		UpdatedAtUs:       2500,
	})
	if err != nil {
		t.Fatalf("UpsertNode update A: %v", err)
	}
	if nAUpdated.CreatedAtUs != nA.CreatedAtUs || nAUpdated.CreatedAtUs != 1000 {
		t.Fatalf("UpsertNode failed to preserve created_at_us: got %d, want 1000", nAUpdated.CreatedAtUs)
	}
	if nAUpdated.State != ports.NodeStateCompleted || nAUpdated.LastAppliedRunSeq != 3 || nAUpdated.InfraRetries != 2 || nAUpdated.UpdatedAtUs != 2500 {
		t.Fatalf("UpsertNode updated fields mismatch: %+v", nAUpdated)
	}

	// Insert nodeC and nodeB with tied created_at_us=500 to verify (created_at_us ASC, node_id ASC).
	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       run1,
		NodeID:      nodeC,
		State:       ports.NodeStateRunning,
		CreatedAtUs: 500,
	}); err != nil {
		t.Fatalf("UpsertNode C: %v", err)
	}
	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       run1,
		NodeID:      nodeB,
		State:       ports.NodeStateSkipped,
		CreatedAtUs: 500,
	}); err != nil {
		t.Fatalf("UpsertNode B: %v", err)
	}

	nodes, err := store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, run1)
	if err != nil {
		t.Fatalf("ListNodesByRun: %v", err)
	}
	if len(nodes) != 3 {
		t.Fatalf("len(nodes) = %d, want 3", len(nodes))
	}
	if nodes[0].NodeID != nodeB || nodes[1].NodeID != nodeC || nodes[2].NodeID != nodeA {
		t.Fatalf("ListNodesByRun order = [%s, %s, %s], want [%s, %s, %s]",
			nodes[0].NodeID, nodes[1].NodeID, nodes[2].NodeID, nodeB, nodeC, nodeA)
	}
}

func TestControlPlaneStore_TenantIsolation(t *testing.T) {
	_, store := openMigratedStore(t)
	ctx := context.Background()

	runID := makeOrderedUUIDv7(t, 100)
	nodeID := makeOrderedUUIDv7(t, 200)

	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		Status:      ports.RunStatusPending,
		CreatedAtUs: 1000,
	}); err != nil {
		t.Fatalf("CreateRun solo-local: %v", err)
	}
	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		NodeID:      nodeID,
		State:       ports.NodeStatePending,
		CreatedAtUs: 1000,
	}); err != nil {
		t.Fatalf("UpsertNode solo-local: %v", err)
	}

	// Cross-tenant GetRun must return ErrNotFound.
	if _, err := store.GetRun(ctx, identity.PlatformTenantUUID, runID); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("cross-tenant GetRun err = %v, want ErrNotFound", err)
	}

	// Cross-tenant UpdateRunStatus must return ErrNotFound.
	expected := ports.RunStatusPending
	if _, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{
		TenantID:       identity.PlatformTenantUUID,
		RunID:          runID,
		Status:         ports.RunStatusRunning,
		ExpectedStatus: &expected,
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("cross-tenant UpdateRunStatus err = %v, want ErrNotFound", err)
	}

	// Cross-tenant UpsertNode must return ErrNotFound due to composite FK (tenant_id, run_id).
	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID: identity.PlatformTenantUUID,
		RunID:    runID,
		NodeID:   nodeID,
		State:    ports.NodeStateRunning,
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("cross-tenant UpsertNode err = %v, want ErrNotFound", err)
	}

	// Cross-tenant ListNodesByRun must return empty slice, nil error.
	nodes, err := store.ListNodesByRun(ctx, identity.PlatformTenantUUID, runID)
	if err != nil {
		t.Fatalf("cross-tenant ListNodesByRun err = %v, want nil", err)
	}
	if nodes == nil || len(nodes) != 0 {
		t.Fatalf("cross-tenant ListNodesByRun = %#v, want non-nil empty slice", nodes)
	}

	// Cross-tenant ListRuns must be empty for PlatformTenantUUID.
	page, err := store.ListRuns(ctx, ports.ListRunsFilter{
		TenantID: identity.PlatformTenantUUID,
	})
	if err != nil {
		t.Fatalf("cross-tenant ListRuns err = %v", err)
	}
	if len(page.Runs) != 0 || page.NextCursor != nil {
		t.Fatalf("cross-tenant ListRuns = %+v, want empty", page)
	}

	// Same NodeID under a different tenant's run: behavior depends on schema PK.
	// If PK is (tenant_id, run_id, node_id), both rows coexist; if PK is (node_id) alone,
	// the second insert must fail with ErrConflict. The test asserts the schema-driven outcome
	// by checking that the write either succeeds (composite PK) or yields ErrConflict (global PK).
	// We check the composite-PK outcome here: the same node ID under a valid platform run must
	// not silently collide with the solo-local node.
	platformRunID := makeOrderedUUIDv7(t, 101)
	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.PlatformTenantUUID,
		RunID:       platformRunID,
		Status:      ports.RunStatusPending,
		CreatedAtUs: 2000,
	}); err != nil {
		t.Fatalf("CreateRun platform: %v", err)
	}
	_, err = store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID:    identity.PlatformTenantUUID,
		RunID:       platformRunID,
		NodeID:      nodeID, // same node ID as in solo-local
		State:       ports.NodeStatePending,
		CreatedAtUs: 2000,
	})
	if err != nil && !errors.Is(err, ports.ErrConflict) {
		t.Fatalf("same node ID across tenants: err = %v, want nil (composite PK) or ErrConflict (global PK)", err)
	}
	// Regardless of PK shape, the solo-local node must remain intact.
	soloNodes, err := store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("ListNodesByRun solo-local after cross-tenant node insert: %v", err)
	}
	if len(soloNodes) != 1 || soloNodes[0].NodeID != nodeID {
		t.Fatalf("solo-local node was disturbed by cross-tenant insert: %+v", soloNodes)
	}
}

func TestControlPlaneStore_ListRunsKeysetAndFilter(t *testing.T) {
	_, store := openMigratedStore(t)
	ctx := context.Background()

	// Create 5 runs with deliberate CreatedAtUs ties and mixed statuses.
	// Expected DESC order: (t=300, r5), (t=200, r4), (t=200, r3), (t=200, r2), (t=100, r1).
	r1 := makeOrderedUUIDv7(t, 1)
	r2 := makeOrderedUUIDv7(t, 2)
	r3 := makeOrderedUUIDv7(t, 3)
	r4 := makeOrderedUUIDv7(t, 4)
	r5 := makeOrderedUUIDv7(t, 5)

	fixtures := []ports.CreateRunParams{
		{TenantID: identity.SoloLocalTenantUUID, RunID: r1, Status: ports.RunStatusRunning, CreatedAtUs: 100},
		{TenantID: identity.SoloLocalTenantUUID, RunID: r2, Status: ports.RunStatusPending, CreatedAtUs: 200},
		{TenantID: identity.SoloLocalTenantUUID, RunID: r3, Status: ports.RunStatusRunning, CreatedAtUs: 200},
		{TenantID: identity.SoloLocalTenantUUID, RunID: r4, Status: ports.RunStatusRunning, CreatedAtUs: 200},
		{TenantID: identity.SoloLocalTenantUUID, RunID: r5, Status: ports.RunStatusCompleted, CreatedAtUs: 300},
	}
	for _, f := range fixtures {
		if _, err := store.CreateRun(ctx, f); err != nil {
			t.Fatalf("CreateRun(%s): %v", f.RunID, err)
		}
	}

	// Unfiltered keyset pagination with Limit=2 (covers tie-break across page boundary).
	p1, err := store.ListRuns(ctx, ports.ListRunsFilter{
		TenantID: identity.SoloLocalTenantUUID,
		Limit:    2,
	})
	if err != nil {
		t.Fatalf("ListRuns page 1: %v", err)
	}
	if len(p1.Runs) != 2 || p1.Runs[0].RunID != r5 || p1.Runs[1].RunID != r4 || p1.NextCursor == nil {
		t.Fatalf("page 1 mismatch: %+v", p1)
	}

	p2, err := store.ListRuns(ctx, ports.ListRunsFilter{
		TenantID: identity.SoloLocalTenantUUID,
		Cursor:   p1.NextCursor,
		Limit:    2,
	})
	if err != nil {
		t.Fatalf("ListRuns page 2: %v", err)
	}
	if len(p2.Runs) != 2 || p2.Runs[0].RunID != r3 || p2.Runs[1].RunID != r2 || p2.NextCursor == nil {
		t.Fatalf("page 2 mismatch: %+v", p2)
	}

	p3, err := store.ListRuns(ctx, ports.ListRunsFilter{
		TenantID: identity.SoloLocalTenantUUID,
		Cursor:   p2.NextCursor,
		Limit:    2,
	})
	if err != nil {
		t.Fatalf("ListRuns page 3: %v", err)
	}
	if len(p3.Runs) != 1 || p3.Runs[0].RunID != r1 || p3.NextCursor != nil {
		t.Fatalf("page 3 mismatch: %+v", p3)
	}

	// Status filter pagination: running runs are [r4, r3, r1].
	runningStatus := ports.RunStatusRunning
	sp1, err := store.ListRuns(ctx, ports.ListRunsFilter{
		TenantID: identity.SoloLocalTenantUUID,
		Status:   &runningStatus,
		Limit:    2,
	})
	if err != nil {
		t.Fatalf("ListRuns status page 1: %v", err)
	}
	if len(sp1.Runs) != 2 || sp1.Runs[0].RunID != r4 || sp1.Runs[1].RunID != r3 || sp1.NextCursor == nil {
		t.Fatalf("status page 1 mismatch: %+v", sp1)
	}

	sp2, err := store.ListRuns(ctx, ports.ListRunsFilter{
		TenantID: identity.SoloLocalTenantUUID,
		Status:   &runningStatus,
		Cursor:   sp1.NextCursor,
		Limit:    2,
	})
	if err != nil {
		t.Fatalf("ListRuns status page 2: %v", err)
	}
	if len(sp2.Runs) != 1 || sp2.Runs[0].RunID != r1 || sp2.NextCursor != nil {
		t.Fatalf("status page 2 mismatch: %+v", sp2)
	}

	// Exact boundary: Limit=3 with 3 matching running runs must yield NextCursor == nil.
	exact, err := store.ListRuns(ctx, ports.ListRunsFilter{
		TenantID: identity.SoloLocalTenantUUID,
		Status:   &runningStatus,
		Limit:    3,
	})
	if err != nil {
		t.Fatalf("ListRuns exact boundary: %v", err)
	}
	if len(exact.Runs) != 3 || exact.NextCursor != nil {
		t.Fatalf("exact boundary mismatch: len=%d nextCursor=%v", len(exact.Runs), exact.NextCursor)
	}

	// Cursor at (150, uuid_777): positioned between r2 (t=200) and r1 (t=100) in DESC
	// order, so only r1 must be returned. The nonexistent RunID proves pagination
	// treats the cursor as a position, not as an FK-validated reference.
	nonexistentCursor := &ports.RunCursor{
		CreatedAtUs: 150,
		RunID:       makeOrderedUUIDv7(t, 777),
	}
	cursorPage, err := store.ListRuns(ctx, ports.ListRunsFilter{
		TenantID: identity.SoloLocalTenantUUID,
		Cursor:   nonexistentCursor,
		Limit:    10,
	})
	if err != nil {
		t.Fatalf("ListRuns with nonexistent cursor RunID err = %v, want nil", err)
	}
	if len(cursorPage.Runs) != 1 || cursorPage.Runs[0].RunID != r1 {
		t.Fatalf("cursor page = %+v, want only [%s]", cursorPage.Runs, r1)
	}
	// Order is DESC (created_at_us DESC, run_id DESC). Cursor at (200, uuid_777) is greater
	// than r4/r3/r2 (all 200 with smaller UUIDs) and less than r5 (300), so page should
	// contain r1 only (created_at_us=100).
	for _, run := range cursorPage.Runs {
		if run.RunID == r2 || run.RunID == r3 || run.RunID == r4 || run.RunID == r5 {
			t.Fatalf("cursor at (200, uuid_777) should not return %s", run.RunID)
		}
	}
	if len(cursorPage.Runs) != 1 || cursorPage.Runs[0].RunID != r1 {
		t.Fatalf("cursor page = %+v, want only [%s]", cursorPage.Runs, r1)
	}

	// Verify default Limit (50) and MaxListRunsLimit clamp (200) on PlatformTenantUUID.
	for i := uint64(1); i <= 205; i++ {
		if _, err := store.CreateRun(ctx, ports.CreateRunParams{
			TenantID:    identity.PlatformTenantUUID,
			RunID:       makeOrderedUUIDv7(t, 1000+i),
			CreatedAtUs: int64(10000 + i),
		}); err != nil {
			t.Fatalf("seed bulk run %d: %v", i, err)
		}
	}

	defaultPage, err := store.ListRuns(ctx, ports.ListRunsFilter{
		TenantID: identity.PlatformTenantUUID,
		Limit:    0,
	})
	if err != nil {
		t.Fatalf("ListRuns default limit: %v", err)
	}
	if len(defaultPage.Runs) != ports.DefaultListRunsLimit || defaultPage.NextCursor == nil {
		t.Fatalf("default limit page len=%d nextCursor=%v, want %d and non-nil",
			len(defaultPage.Runs), defaultPage.NextCursor, ports.DefaultListRunsLimit)
	}

	clampedPage, err := store.ListRuns(ctx, ports.ListRunsFilter{
		TenantID: identity.PlatformTenantUUID,
		Limit:    999,
	})
	if err != nil {
		t.Fatalf("ListRuns clamped limit: %v", err)
	}
	if len(clampedPage.Runs) != ports.MaxListRunsLimit || clampedPage.NextCursor == nil {
		t.Fatalf("clamped limit page len=%d nextCursor=%v, want %d and non-nil",
			len(clampedPage.Runs), clampedPage.NextCursor, ports.MaxListRunsLimit)
	}

	tailPage, err := store.ListRuns(ctx, ports.ListRunsFilter{
		TenantID: identity.PlatformTenantUUID,
		Cursor:   clampedPage.NextCursor,
		Limit:    999,
	})
	if err != nil {
		t.Fatalf("ListRuns tail after clamped: %v", err)
	}
	if len(tailPage.Runs) != 5 || tailPage.NextCursor != nil {
		t.Fatalf("tail page len=%d nextCursor=%v, want 5 and nil", len(tailPage.Runs), tailPage.NextCursor)
	}
}

func TestControlPlaneStore_InputValidationAndErrorMapping(t *testing.T) {
	db, store := openMigratedStore(t)
	ctx := context.Background()

	validRun := makeOrderedUUIDv7(t, 1)
	validNode := makeOrderedUUIDv7(t, 2)
	zeroUUID := identity.BinaryUUID{}
	var zeroTenant identity.TenantID
	badStatus := ports.RunStatus("bogus")
	badNodeState := ports.NodeState("bogus")

	invalidCases := []struct {
		name string
		fn   func() error
	}{
		{"CreateRun_zero_tenant", func() error {
			_, err := store.CreateRun(ctx, ports.CreateRunParams{TenantID: zeroTenant, RunID: validRun})
			return err
		}},
		{"CreateRun_zero_run", func() error {
			_, err := store.CreateRun(ctx, ports.CreateRunParams{TenantID: identity.SoloLocalTenantUUID, RunID: zeroUUID})
			return err
		}},
		{"CreateRun_bad_status", func() error {
			_, err := store.CreateRun(ctx, ports.CreateRunParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, Status: badStatus})
			return err
		}},
		{"CreateRun_neg_seq", func() error {
			_, err := store.CreateRun(ctx, ports.CreateRunParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, NextRunSeq: -1})
			return err
		}},
		{"CreateRun_neg_created", func() error {
			_, err := store.CreateRun(ctx, ports.CreateRunParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, CreatedAtUs: -1})
			return err
		}},
		{"CreateRun_neg_updated", func() error {
			_, err := store.CreateRun(ctx, ports.CreateRunParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, UpdatedAtUs: -1})
			return err
		}},
		{"GetRun_zero_tenant", func() error {
			_, err := store.GetRun(ctx, zeroTenant, validRun)
			return err
		}},
		{"GetRun_zero_run", func() error {
			_, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, zeroUUID)
			return err
		}},
		{"ListRuns_zero_tenant", func() error {
			_, err := store.ListRuns(ctx, ports.ListRunsFilter{TenantID: zeroTenant})
			return err
		}},
		{"ListRuns_bad_status", func() error {
			_, err := store.ListRuns(ctx, ports.ListRunsFilter{TenantID: identity.SoloLocalTenantUUID, Status: &badStatus})
			return err
		}},
		{"ListRuns_cursor_neg_ts", func() error {
			_, err := store.ListRuns(ctx, ports.ListRunsFilter{
				TenantID: identity.SoloLocalTenantUUID,
				Cursor:   &ports.RunCursor{CreatedAtUs: -1, RunID: validRun},
			})
			return err
		}},
		{"ListRuns_cursor_zero_run", func() error {
			_, err := store.ListRuns(ctx, ports.ListRunsFilter{
				TenantID: identity.SoloLocalTenantUUID,
				Cursor:   &ports.RunCursor{CreatedAtUs: 10, RunID: zeroUUID},
			})
			return err
		}},
		{"UpdateRunStatus_zero_tenant", func() error {
			_, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{TenantID: zeroTenant, RunID: validRun, Status: ports.RunStatusRunning})
			return err
		}},
		{"UpdateRunStatus_zero_run", func() error {
			_, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{TenantID: identity.SoloLocalTenantUUID, RunID: zeroUUID, Status: ports.RunStatusRunning})
			return err
		}},
		{"UpdateRunStatus_empty_status", func() error {
			_, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun})
			return err
		}},
		{"UpdateRunStatus_bad_expected", func() error {
			_, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, Status: ports.RunStatusRunning, ExpectedStatus: &badStatus})
			return err
		}},
		{"UpdateRunStatus_neg_updated", func() error {
			_, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, Status: ports.RunStatusRunning, UpdatedAtUs: -1})
			return err
		}},
		{"UpsertNode_zero_tenant", func() error {
			_, err := store.UpsertNode(ctx, ports.UpsertNodeParams{TenantID: zeroTenant, RunID: validRun, NodeID: validNode, State: ports.NodeStatePending})
			return err
		}},
		{"UpsertNode_zero_run", func() error {
			_, err := store.UpsertNode(ctx, ports.UpsertNodeParams{TenantID: identity.SoloLocalTenantUUID, RunID: zeroUUID, NodeID: validNode, State: ports.NodeStatePending})
			return err
		}},
		{"UpsertNode_zero_node", func() error {
			_, err := store.UpsertNode(ctx, ports.UpsertNodeParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, NodeID: zeroUUID, State: ports.NodeStatePending})
			return err
		}},
		{"UpsertNode_bad_state", func() error {
			_, err := store.UpsertNode(ctx, ports.UpsertNodeParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, NodeID: validNode, State: badNodeState})
			return err
		}},
		{"UpsertNode_neg_seq", func() error {
			_, err := store.UpsertNode(ctx, ports.UpsertNodeParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, NodeID: validNode, State: ports.NodeStatePending, LastAppliedRunSeq: -1})
			return err
		}},
		{"UpsertNode_neg_retries", func() error {
			_, err := store.UpsertNode(ctx, ports.UpsertNodeParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, NodeID: validNode, State: ports.NodeStatePending, InfraRetries: -1})
			return err
		}},
		{"UpsertNode_neg_created", func() error {
			_, err := store.UpsertNode(ctx, ports.UpsertNodeParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, NodeID: validNode, State: ports.NodeStatePending, CreatedAtUs: -1})
			return err
		}},
		{"UpsertNode_neg_updated", func() error {
			_, err := store.UpsertNode(ctx, ports.UpsertNodeParams{TenantID: identity.SoloLocalTenantUUID, RunID: validRun, NodeID: validNode, State: ports.NodeStatePending, UpdatedAtUs: -1})
			return err
		}},
		{"ListNodesByRun_zero_tenant", func() error {
			_, err := store.ListNodesByRun(ctx, zeroTenant, validRun)
			return err
		}},
		{"ListNodesByRun_zero_run", func() error {
			_, err := store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, zeroUUID)
			return err
		}},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.fn(); !errors.Is(err, ports.ErrInvalidInput) {
				t.Fatalf("%s: err = %v, want ErrInvalidInput", tc.name, err)
			}
		})
	}

	// Limit <= 0 is clamped to DefaultListRunsLimit, not rejected as invalid.
	// Limit: -1 and Limit: 0 must return the same page (both use the default).
	zeroLimitPage, err := store.ListRuns(ctx, ports.ListRunsFilter{
		TenantID: identity.SoloLocalTenantUUID,
		Limit:    0,
	})
	if err != nil {
		t.Fatalf("ListRuns(Limit=0): %v", err)
	}
	negLimitPage, err := store.ListRuns(ctx, ports.ListRunsFilter{
		TenantID: identity.SoloLocalTenantUUID,
		Limit:    -1,
	})
	if err != nil {
		t.Fatalf("ListRuns(Limit=-1): %v", err)
	}
	if len(negLimitPage.Runs) != len(zeroLimitPage.Runs) {
		t.Fatalf("Limit=-1 returned %d runs, want %d (same as Limit=0 default)",
			len(negLimitPage.Runs), len(zeroLimitPage.Runs))
	}
	if (negLimitPage.NextCursor == nil) != (zeroLimitPage.NextCursor == nil) {
		t.Fatalf("Limit=-1 NextCursor presence = %v, want %v (same as Limit=0)",
			negLimitPage.NextCursor == nil, zeroLimitPage.NextCursor == nil)
	}

	// Verify mapSQLiteError handles SQLITE_CONSTRAINT_CHECK (275) and SQLITE_CONSTRAINT_UNIQUE (2067).
	err = db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, execErr := tx.ExecContext(
			ctx,
			"INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'invalid_status', 1, 1, 1)",
			identity.SoloLocalTenantUUID,
			validRun,
		)
		return mapSQLiteError(execErr)
	})
	if !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("CHECK constraint mapped err = %v, want ErrInvalidInput", err)
	}

	err = db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, execErr := tx.ExecContext(
			ctx,
			"INSERT INTO tenants (tenant_id, slug, status, is_system, next_revocation_seq, created_at_us) VALUES (?, 'solo-local', 'active', 0, 1, 1)",
			makeTenantID(t, 777),
		)
		return mapSQLiteError(execErr)
	})
	if !errors.Is(err, ports.ErrConflict) {
		t.Fatalf("UNIQUE constraint mapped err = %v, want ErrConflict", err)
	}

	// Verify mapSQLiteError handles SQLITE_CONSTRAINT_FOREIGNKEY -> ErrNotFound.
	err = db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, execErr := tx.ExecContext(
			ctx,
			`INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us)
			 VALUES (?, ?, ?, 'pending', 0, 0, 1, 1)`,
			identity.SoloLocalTenantUUID,
			makeOrderedUUIDv7(t, 555), // nonexistent run
			makeOrderedUUIDv7(t, 556), // node_id
		)
		return mapSQLiteError(execErr)
	})
	if !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("FOREIGN KEY constraint mapped err = %v, want ErrNotFound", err)
	}
}
