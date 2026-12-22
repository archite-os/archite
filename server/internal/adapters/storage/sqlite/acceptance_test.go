package sqlite_test

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/config"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func mustUUIDv7(t *testing.T, seq uint64) identity.BinaryUUID {
	t.Helper()
	var b [16]byte
	b[0] = 0x01
	b[1] = 0x96
	b[2] = 0x5f
	b[3] = 0x2e
	binary.BigEndian.PutUint64(b[8:16], seq)
	b[6] = 0x70
	b[8] = (b[8] & 0x3f) | 0x80

	u, err := identity.BinaryUUIDFromBytes(b[:])
	if err != nil {
		t.Fatalf("BinaryUUIDFromBytes(%d): %v", seq, err)
	}
	return u
}

func mustTenantID(t *testing.T, seq uint64) identity.TenantID {
	t.Helper()
	u := mustUUIDv7(t, seq)
	tid, err := identity.TenantIDFromBytes(u[:])
	if err != nil {
		t.Fatalf("TenantIDFromBytes(%d): %v", seq, err)
	}
	return tid
}

func bootAcceptanceStore(t *testing.T, ctx context.Context, dbPath string) (*sqlite.DB, ports.ControlPlaneStore) {
	t.Helper()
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

	return db, sqlite.NewControlPlaneStore(db)
}

// Do NOT add t.Parallel() here: t.Setenv mutates process-global env and
// config.Load reads it.
func TestAcceptance_StorageBootAndPersistenceAcrossReopen(t *testing.T) {
	ctx := t.Context()

	dataHome := t.TempDir()
	t.Setenv("XDG_DATA_HOME", dataHome)
	t.Setenv("ARCHITE_DATA_DIR", "")
	t.Setenv("ARCHITE_CORE_DB_PATH", "")

	cfg := config.Load("acceptance-test")
	wantDataDir := filepath.Join(dataHome, "archite")
	wantDBPath := filepath.Join(wantDataDir, "core.db")
	if cfg.DataDir != wantDataDir {
		t.Fatalf("cfg.DataDir = %q, want %q", cfg.DataDir, wantDataDir)
	}
	if cfg.CoreDBPath != wantDBPath {
		t.Fatalf("cfg.CoreDBPath = %q, want %q", cfg.CoreDBPath, wantDBPath)
	}

	db, err := sqlite.Open(ctx, cfg.CoreDBPath)
	if err != nil {
		t.Fatalf("sqlite.Open(%q): %v", cfg.CoreDBPath, err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = db.Close()
		}
	})

	if db.Path() != cfg.CoreDBPath {
		t.Fatalf("db.Path() = %q, want %q", db.Path(), cfg.CoreDBPath)
	}
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("db.PingContext: %v", err)
	}

	if runtime.GOOS != "windows" {
		dirInfo, err := os.Stat(cfg.DataDir)
		if err != nil {
			t.Fatalf("stat DataDir: %v", err)
		}
		if perm := dirInfo.Mode().Perm(); perm != 0o700 {
			t.Fatalf("DataDir perm = %#o, want 0700", perm)
		}
		dbInfo, err := os.Stat(cfg.CoreDBPath)
		if err != nil {
			t.Fatalf("stat CoreDBPath: %v", err)
		}
		if perm := dbInfo.Mode().Perm(); perm != 0o600 {
			t.Fatalf("CoreDBPath perm = %#o, want 0600", perm)
		}
	}

	if err := migrations.Migrate(ctx, db); err != nil {
		t.Fatalf("migrations.Migrate: %v", err)
	}
	if err := migrations.SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("migrations.SeedSystemTenants: %v", err)
	}

	var store ports.ControlPlaneStore = sqlite.NewControlPlaneStore(db)

	runID := mustUUIDv7(t, 1001)
	nodeA := mustUUIDv7(t, 2001)
	nodeB := mustUUIDv7(t, 2002)

	createdRun, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		Status:      ports.RunStatusPending,
		NextRunSeq:  1,
		CreatedAtUs: 1_000_000,
		UpdatedAtUs: 1_000_000,
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	if createdRun.TenantID != identity.SoloLocalTenantUUID || createdRun.RunID != runID || createdRun.Status != ports.RunStatusPending {
		t.Fatalf("unexpected createdRun: %+v", createdRun)
	}

	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID:          identity.SoloLocalTenantUUID,
		RunID:             runID,
		NodeID:            nodeA,
		State:             ports.NodeStatePending,
		LastAppliedRunSeq: 0,
		InfraRetries:      0,
		CreatedAtUs:       1_000_100,
		UpdatedAtUs:       1_000_100,
	}); err != nil {
		t.Fatalf("UpsertNode(nodeA initial): %v", err)
	}

	// Update nodeA via UpsertNode; CreatedAtUs should remain preserved at 1_000_100.
	updatedNodeA, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID:          identity.SoloLocalTenantUUID,
		RunID:             runID,
		NodeID:            nodeA,
		State:             ports.NodeStateCompleted,
		LastAppliedRunSeq: 2,
		InfraRetries:      1,
		CreatedAtUs:       9_999_999,
		UpdatedAtUs:       1_000_500,
	})
	if err != nil {
		t.Fatalf("UpsertNode(nodeA update): %v", err)
	}
	if updatedNodeA.CreatedAtUs != 1_000_100 {
		t.Fatalf("UpsertNode changed CreatedAtUs = %d, want 1000100", updatedNodeA.CreatedAtUs)
	}

	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID:          identity.SoloLocalTenantUUID,
		RunID:             runID,
		NodeID:            nodeB,
		State:             ports.NodeStateRunning,
		LastAppliedRunSeq: 3,
		InfraRetries:      0,
		CreatedAtUs:       1_000_200,
		UpdatedAtUs:       1_000_200,
	}); err != nil {
		t.Fatalf("UpsertNode(nodeB): %v", err)
	}

	expectedPending := ports.RunStatusPending
	updatedRun, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{
		TenantID:       identity.SoloLocalTenantUUID,
		RunID:          runID,
		Status:         ports.RunStatusRunning,
		ExpectedStatus: &expectedPending,
		UpdatedAtUs:    1_000_600,
	})
	if err != nil {
		t.Fatalf("UpdateRunStatus: %v", err)
	}
	if updatedRun.Status != ports.RunStatusRunning || updatedRun.UpdatedAtUs != 1_000_600 {
		t.Fatalf("unexpected updatedRun: %+v", updatedRun)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("first db.Close(): %v", err)
	}
	closed = true

	// Reopen core.db, verify idempotent re-migrate & re-seed, and confirm persisted state.
	reopenedDB, err := sqlite.Open(ctx, cfg.CoreDBPath)
	if err != nil {
		t.Fatalf("reopen sqlite.Open(%q): %v", cfg.CoreDBPath, err)
	}
	reopenedClosed := false
	t.Cleanup(func() {
		if !reopenedClosed {
			_ = reopenedDB.Close()
		}
	})

	if err := migrations.Migrate(ctx, reopenedDB); err != nil {
		t.Fatalf("re-run migrations.Migrate: %v", err)
	}
	if err := migrations.SeedSystemTenants(ctx, reopenedDB); err != nil {
		t.Fatalf("re-run migrations.SeedSystemTenants: %v", err)
	}

	var reopenedStore ports.ControlPlaneStore = sqlite.NewControlPlaneStore(reopenedDB)

	gotRun, err := reopenedStore.GetRun(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("reopened GetRun: %v", err)
	}
	if gotRun != updatedRun {
		t.Fatalf("reopened GetRun = %+v, want %+v", gotRun, updatedRun)
	}

	gotNodes, err := reopenedStore.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("reopened ListNodesByRun: %v", err)
	}
	if len(gotNodes) != 2 {
		t.Fatalf("len(ListNodesByRun) = %d, want 2", len(gotNodes))
	}
	if gotNodes[0].NodeID != nodeA || gotNodes[0].State != ports.NodeStateCompleted || gotNodes[0].LastAppliedRunSeq != 2 || gotNodes[0].InfraRetries != 1 {
		t.Fatalf("unexpected node[0] after reopen: %+v", gotNodes[0])
	}
	if gotNodes[1].NodeID != nodeB || gotNodes[1].State != ports.NodeStateRunning || gotNodes[1].LastAppliedRunSeq != 3 {
		t.Fatalf("unexpected node[1] after reopen: %+v", gotNodes[1])
	}

	if err := reopenedDB.Close(); err != nil {
		t.Fatalf("reopenedDB.Close(): %v", err)
	}
	reopenedClosed = true
}

func TestAcceptance_TenantIsolationAndForeignKeys(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	_, store := bootAcceptanceStore(t, ctx, dbPath)

	soloRunID := mustUUIDv7(t, 3001)
	soloNodeID := mustUUIDv7(t, 4001)
	platformRunID := mustUUIDv7(t, 3002)

	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    soloRunID,
	}); err != nil {
		t.Fatalf("CreateRun(solo): %v", err)
	}
	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    soloRunID,
		NodeID:   soloNodeID,
		State:    ports.NodeStatePending,
	}); err != nil {
		t.Fatalf("UpsertNode(solo): %v", err)
	}
	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID: identity.PlatformTenantUUID,
		RunID:    platformRunID,
	}); err != nil {
		t.Fatalf("CreateRun(platform): %v", err)
	}

	// Cross-tenant GetRun must return ErrNotFound.
	if _, err := store.GetRun(ctx, identity.PlatformTenantUUID, soloRunID); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("cross-tenant GetRun err = %v, want ErrNotFound", err)
	}

	// Cross-tenant ListNodesByRun must return an empty slice with nil error.
	crossNodes, err := store.ListNodesByRun(ctx, identity.PlatformTenantUUID, soloRunID)
	if err != nil {
		t.Fatalf("cross-tenant ListNodesByRun err = %v, want nil", err)
	}
	if len(crossNodes) != 0 {
		t.Fatalf("cross-tenant ListNodesByRun len = %d, want 0", len(crossNodes))
	}

	// Cross-tenant ListRuns must only return the caller tenant's runs.
	platformPage, err := store.ListRuns(ctx, ports.ListRunsFilter{TenantID: identity.PlatformTenantUUID})
	if err != nil {
		t.Fatalf("ListRuns(platform): %v", err)
	}
	if len(platformPage.Runs) != 1 || platformPage.Runs[0].RunID != platformRunID {
		t.Fatalf("unexpected platform ListRuns result: %+v", platformPage.Runs)
	}

	// Cross-tenant UpdateRunStatus and UpsertNode must return ErrNotFound.
	if _, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{
		TenantID: identity.PlatformTenantUUID,
		RunID:    soloRunID,
		Status:   ports.RunStatusRunning,
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("cross-tenant UpdateRunStatus err = %v, want ErrNotFound", err)
	}
	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID: identity.PlatformTenantUUID,
		RunID:    soloRunID,
		NodeID:   mustUUIDv7(t, 4002),
		State:    ports.NodeStatePending,
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("cross-tenant UpsertNode err = %v, want ErrNotFound", err)
	}

	// Unseeded random TenantID must fail FK check with ErrNotFound.
	unseededTenant := mustTenantID(t, 99999)
	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID: unseededTenant,
		RunID:    mustUUIDv7(t, 3003),
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("CreateRun(unseeded tenant) err = %v, want ErrNotFound", err)
	}

	// ListRuns on a valid-format but unseeded TenantID must return an empty
	// list without error (semantic empty, not an input error).
	unseededPage, err := store.ListRuns(ctx, ports.ListRunsFilter{TenantID: unseededTenant})
	if err != nil {
		t.Fatalf("ListRuns(unseeded tenant) err = %v, want nil", err)
	}
	if len(unseededPage.Runs) != 0 {
		t.Fatalf("ListRuns(unseeded tenant) len = %d, want 0", len(unseededPage.Runs))
	}

	// ListRuns on a zero TenantID must fail closed with ErrInvalidInput
	// (invalid UUID format, distinct from the unseeded-valid-UUID case above).
	if _, err := store.ListRuns(ctx, ports.ListRunsFilter{TenantID: identity.TenantID{}}); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("ListRuns(zero tenant) err = %v, want ErrInvalidInput", err)
	}

	// Nonexistent RunID under seeded tenant must fail FK check with ErrNotFound.
	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    mustUUIDv7(t, 3999),
		NodeID:   mustUUIDv7(t, 4003),
		State:    ports.NodeStatePending,
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("UpsertNode(missing run) err = %v, want ErrNotFound", err)
	}

	// Zero UUIDs must fail closed with ErrInvalidInput.
	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID: identity.TenantID{},
		RunID:    mustUUIDv7(t, 3004),
	}); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("CreateRun(zero tenant) err = %v, want ErrInvalidInput", err)
	}
	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    identity.BinaryUUID{},
	}); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("CreateRun(zero run) err = %v, want ErrInvalidInput", err)
	}
}

func TestAcceptance_ConcurrentStoreStress(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	db, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open(%q): %v", dbPath, err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = db.Close()
		}
	})

	if err := migrations.Migrate(ctx, db); err != nil {
		t.Fatalf("migrations.Migrate: %v", err)
	}
	if err := migrations.SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("migrations.SeedSystemTenants: %v", err)
	}

	var store ports.ControlPlaneStore = sqlite.NewControlPlaneStore(db)

	const (
		numWriters    = 16
		runsPerWriter = 5
		nodesPerRun   = 2
		numReaders    = 8
	)

	// Precompute every UUID on the test goroutine. mustUUIDv7 calls t.Fatalf
	// on failure, which is illegal from a non-test goroutine.
	type runJob struct {
		runID   identity.BinaryUUID
		nodeIDs []identity.BinaryUUID
	}
	runJobs := make([][]runJob, numWriters)
	for w := 0; w < numWriters; w++ {
		runJobs[w] = make([]runJob, runsPerWriter)
		for r := 0; r < runsPerWriter; r++ {
			seq := uint64(w*100 + r + 1)
			nodeIDs := make([]identity.BinaryUUID, nodesPerRun)
			for n := 0; n < nodesPerRun; n++ {
				nodeIDs[n] = mustUUIDv7(t, 20_000+seq*10+uint64(n))
			}
			runJobs[w][r] = runJob{
				runID:   mustUUIDv7(t, 10_000+seq),
				nodeIDs: nodeIDs,
			}
		}
	}

	var (
		writerWG   sync.WaitGroup
		readerWG   sync.WaitGroup
		writesDone atomic.Bool
		errCh      = make(chan error, numWriters+numReaders)
	)

	for w := 0; w < numWriters; w++ {
		writerWG.Add(1)
		go func(workerID int) {
			defer writerWG.Done()
			for r := 0; r < runsPerWriter; r++ {
				job := runJobs[workerID][r]

				if _, err := store.CreateRun(ctx, ports.CreateRunParams{
					TenantID: identity.SoloLocalTenantUUID,
					RunID:    job.runID,
				}); err != nil {
					errCh <- err
					return
				}

				for n := 0; n < nodesPerRun; n++ {
					if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
						TenantID: identity.SoloLocalTenantUUID,
						RunID:    job.runID,
						NodeID:   job.nodeIDs[n],
						State:    ports.NodeStateRunning,
					}); err != nil {
						errCh <- err
						return
					}
				}

				expected := ports.RunStatusPending
				if _, err := store.UpdateRunStatus(ctx, ports.UpdateRunStatusParams{
					TenantID:       identity.SoloLocalTenantUUID,
					RunID:          job.runID,
					Status:         ports.RunStatusCompleted,
					ExpectedStatus: &expected,
				}); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}

	for r := 0; r < numReaders; r++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for !writesDone.Load() {
				if err := db.PingContext(ctx); err != nil {
					errCh <- err
					return
				}
				page, err := store.ListRuns(ctx, ports.ListRunsFilter{
					TenantID: identity.SoloLocalTenantUUID,
					Limit:    20,
				})
				if err != nil {
					errCh <- err
					return
				}
				if len(page.Runs) > 0 {
					sample := page.Runs[0]
					if _, err := store.GetRun(ctx, identity.SoloLocalTenantUUID, sample.RunID); err != nil {
						errCh <- err
						return
					}
					if _, err := store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, sample.RunID); err != nil {
						errCh <- err
						return
					}
				}
			}
		}()
	}

	writerWG.Wait()
	writesDone.Store(true)
	readerWG.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent store error: %v", err)
	}

	// Verify all created runs and their nodes via paginated ListRuns.
	var totalRuns int
	var totalNodes int
	var cursor *ports.RunCursor
	iters := 0
	const maxPaginationIters = 100
	for {
		iters++
		if iters > maxPaginationIters {
			t.Fatalf("pagination did not terminate within %d iterations", maxPaginationIters)
		}
		page, err := store.ListRuns(ctx, ports.ListRunsFilter{
			TenantID: identity.SoloLocalTenantUUID,
			Cursor:   cursor,
			Limit:    25,
		})
		if err != nil {
			t.Fatalf("final ListRuns: %v", err)
		}
		for _, run := range page.Runs {
			if run.Status != ports.RunStatusCompleted {
				t.Fatalf("run %s status = %q, want completed", run.RunID, run.Status)
			}
			nodes, err := store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, run.RunID)
			if err != nil {
				t.Fatalf("final ListNodesByRun(%s): %v", run.RunID, err)
			}
			totalNodes += len(nodes)
		}
		totalRuns += len(page.Runs)
		if page.NextCursor == nil {
			break
		}
		cursor = page.NextCursor
	}

	wantRuns := numWriters * runsPerWriter
	wantNodes := wantRuns * nodesPerRun
	if totalRuns != wantRuns {
		t.Fatalf("totalRuns = %d, want %d", totalRuns, wantRuns)
	}
	if totalNodes != wantNodes {
		t.Fatalf("totalNodes = %d, want %d", totalNodes, wantNodes)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("db.Close(): %v", err)
	}
	closed = true
}
