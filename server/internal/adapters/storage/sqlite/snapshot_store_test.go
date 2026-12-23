package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/sqlcgen"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestSnapshotStore_PaginationOrderLegacyFallbackAndIsolation(t *testing.T) {
	db, store := openOutboxTestStore(t)
	ctx := context.Background()

	ts := int64(1_700_000_000_000_000)
	runID := mustUUIDv7(t, 801)
	if _, err := store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID,
		ScopeID:          "repo/snap",
		Objective:        "snapshot pagination",
		EffectiveTier:    ports.ExecutionTierStandard,
		OccurredAtUs:     ts,
		ServerEventBytes: []byte("ev-1"),
	}); err != nil {
		t.Fatalf("CreateRunSummary: %v", err)
	}

	// Empty nodes run returns HasMore=false and NextRunSeq=2.
	emptyPage, err := store.GetSnapshotPage1(ctx, identity.SoloLocalTenantUUID, runID, 10)
	if err != nil {
		t.Fatalf("GetSnapshotPage1 empty: %v", err)
	}
	if len(emptyPage.Nodes) != 0 || emptyPage.HasMore || emptyPage.Summary.NextRunSeq != 2 {
		t.Fatalf("emptyPage = %+v, want 0 nodes, HasMore=false, NextRunSeq=2", emptyPage)
	}

	// Insert 5 nodes with created_at_us intentionally reversed vs node_id byte order
	// so pagination must follow node_id ASC rather than created_at_us.
	nodeIDs := make([]identity.BinaryUUID, 5)
	for i := range nodeIDs {
		nodeIDs[i] = mustUUIDv7(t, uint64(810+i))
	}
	slices.SortFunc(nodeIDs, func(a, b identity.BinaryUUID) int {
		return slices.Compare(a[:], b[:])
	})

	states := []ports.NodeState{
		ports.NodeStatePending,
		ports.NodeStateRunning,
		ports.NodeStateCompleted,
		ports.NodeStateFailed,
		ports.NodeStateSkipped,
	}
	for i, nid := range nodeIDs {
		if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
			TenantID:          identity.SoloLocalTenantUUID,
			RunID:             runID,
			NodeID:            nid,
			State:             states[i],
			LastAppliedRunSeq: int64(i + 2),
			InfraRetries:      int64(i),
			CreatedAtUs:       ts + int64(100-i),
			UpdatedAtUs:       ts + int64(200+i),
		}); err != nil {
			t.Fatalf("UpsertNode[%d]: %v", i, err)
		}
	}

	// Page 1 (limit=2): states[0]=PENDING/seq=2/retries=0, states[1]=RUNNING/seq=3/retries=1.
	p1, err := store.GetSnapshotPage1(ctx, identity.SoloLocalTenantUUID, runID, 2)
	if err != nil {
		t.Fatalf("GetSnapshotPage1(2): %v", err)
	}
	if !p1.HasMore || len(p1.Nodes) != 2 || p1.Nodes[0].NodeID != nodeIDs[0] || p1.Nodes[1].NodeID != nodeIDs[1] {
		t.Fatalf("p1 mismatch: %+v", p1)
	}
	if p1.Nodes[0].State != ports.NodeStatePending || p1.Nodes[0].LastAppliedRunSeq != 2 || p1.Nodes[0].InfraRetries != 0 {
		t.Fatalf("p1.Nodes[0] = (state=%s seq=%d retries=%d), want (PENDING 2 0)",
			p1.Nodes[0].State, p1.Nodes[0].LastAppliedRunSeq, p1.Nodes[0].InfraRetries)
	}
	if p1.Nodes[1].State != ports.NodeStateRunning || p1.Nodes[1].LastAppliedRunSeq != 3 || p1.Nodes[1].InfraRetries != 1 {
		t.Fatalf("p1.Nodes[1] = (state=%s seq=%d retries=%d), want (RUNNING 3 1)",
			p1.Nodes[1].State, p1.Nodes[1].LastAppliedRunSeq, p1.Nodes[1].InfraRetries)
	}

	// Page 2 (limit=2): states[2]=COMPLETED/seq=4/retries=2, states[3]=FAILED/seq=5/retries=3.
	p2, err := store.GetSnapshotNextPage(ctx, identity.SoloLocalTenantUUID, runID, p1.Nodes[1].NodeID, 2)
	if err != nil {
		t.Fatalf("GetSnapshotNextPage p2: %v", err)
	}
	if !p2.HasMore || len(p2.Nodes) != 2 || p2.Nodes[0].NodeID != nodeIDs[2] || p2.Nodes[1].NodeID != nodeIDs[3] || p2.MinRetainedRunSeq != 1 {
		t.Fatalf("p2 mismatch: %+v", p2)
	}
	if p2.Nodes[0].State != ports.NodeStateCompleted || p2.Nodes[0].LastAppliedRunSeq != 4 || p2.Nodes[0].InfraRetries != 2 {
		t.Fatalf("p2.Nodes[0] = (state=%s seq=%d retries=%d), want (COMPLETED 4 2)",
			p2.Nodes[0].State, p2.Nodes[0].LastAppliedRunSeq, p2.Nodes[0].InfraRetries)
	}
	if p2.Nodes[1].State != ports.NodeStateFailed || p2.Nodes[1].LastAppliedRunSeq != 5 || p2.Nodes[1].InfraRetries != 3 {
		t.Fatalf("p2.Nodes[1] = (state=%s seq=%d retries=%d), want (FAILED 5 3)",
			p2.Nodes[1].State, p2.Nodes[1].LastAppliedRunSeq, p2.Nodes[1].InfraRetries)
	}

	// Page 3 (limit=2, final single item): states[4]=SKIPPED/seq=6/retries=4.
	p3, err := store.GetSnapshotNextPage(ctx, identity.SoloLocalTenantUUID, runID, p2.Nodes[1].NodeID, 2)
	if err != nil {
		t.Fatalf("GetSnapshotNextPage p3: %v", err)
	}
	if p3.HasMore || len(p3.Nodes) != 1 || p3.Nodes[0].NodeID != nodeIDs[4] {
		t.Fatalf("p3 mismatch: %+v", p3)
	}
	if p3.Nodes[0].State != ports.NodeStateSkipped || p3.Nodes[0].LastAppliedRunSeq != 6 || p3.Nodes[0].InfraRetries != 4 {
		t.Fatalf("p3.Nodes[0] = (state=%s seq=%d retries=%d), want (SKIPPED 6 4)",
			p3.Nodes[0].State, p3.Nodes[0].LastAppliedRunSeq, p3.Nodes[0].InfraRetries)
	}

	// Advance min_retained_run_seq and verify GetSnapshotNextPage observes it.
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := sqlcgen.New(tx).AdvanceMinRetainedRunSeq(ctx, sqlcgen.AdvanceMinRetainedRunSeqParams{
			MinRetainedRunSeq: 5,
			TenantID:          identity.SoloLocalTenantUUID,
			RunID:             runID,
		})
		return err
	}); err != nil {
		t.Fatalf("AdvanceMinRetainedRunSeq: %v", err)
	}
	p3Updated, err := store.GetSnapshotNextPage(ctx, identity.SoloLocalTenantUUID, runID, p2.Nodes[1].NodeID, 2)
	if err != nil {
		t.Fatalf("GetSnapshotNextPage after retention advance: %v", err)
	}
	if p3Updated.MinRetainedRunSeq != 5 {
		t.Fatalf("MinRetainedRunSeq = %d, want 5", p3Updated.MinRetainedRunSeq)
	}

	// Cross-tenant and missing run return ErrNotFound on both Page1 and NextPage.
	missingID := mustUUIDv7(t, 899)
	if _, err := store.GetSnapshotPage1(ctx, identity.PlatformTenantUUID, runID, 10); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("foreign GetSnapshotPage1 err = %v, want ErrNotFound", err)
	}
	if _, err := store.GetSnapshotPage1(ctx, identity.SoloLocalTenantUUID, missingID, 10); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("missing GetSnapshotPage1 err = %v, want ErrNotFound", err)
	}
	if _, err := store.GetSnapshotNextPage(ctx, identity.PlatformTenantUUID, runID, nodeIDs[0], 10); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("foreign GetSnapshotNextPage err = %v, want ErrNotFound", err)
	}
	if _, err := store.GetSnapshotNextPage(ctx, identity.SoloLocalTenantUUID, missingID, nodeIDs[0], 10); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("missing GetSnapshotNextPage err = %v, want ErrNotFound", err)
	}

	// Paginating from the last node ID must return an empty page (strict `>`).
	pastEnd, err := store.GetSnapshotNextPage(ctx, identity.SoloLocalTenantUUID, runID, nodeIDs[4], 10)
	if err != nil {
		t.Fatalf("GetSnapshotNextPage(after=last): %v", err)
	}
	if pastEnd.HasMore || len(pastEnd.Nodes) != 0 {
		t.Fatalf("GetSnapshotNextPage(after=last) = %+v, want 0 nodes HasMore=false", pastEnd)
	}

	// Legacy run with run_state='' falls back deterministically from status.
	legRunID := mustUUIDv7(t, 880)
	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       legRunID,
		Status:      ports.RunStatusRunning,
		NextRunSeq:  7,
		CreatedAtUs: ts,
	}); err != nil {
		t.Fatalf("CreateRun legacy: %v", err)
	}
	legPage, err := store.GetSnapshotPage1(ctx, identity.SoloLocalTenantUUID, legRunID, 10)
	if err != nil {
		t.Fatalf("GetSnapshotPage1 legacy: %v", err)
	}
	if legPage.Summary.State != ports.RunStateRunning || legPage.Summary.NextRunSeq != 7 {
		t.Fatalf("legacy summary = %+v, want RUNNING NextRunSeq=7", legPage.Summary)
	}

	// Invalid UUID inputs rejected with ErrInvalidInput.
	if _, err := store.GetSnapshotPage1(ctx, identity.TenantID{}, runID, 10); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("zero tenant err = %v, want ErrInvalidInput", err)
	}
	if _, err := store.GetSnapshotNextPage(ctx, identity.SoloLocalTenantUUID, runID, identity.BinaryUUID{}, 10); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("zero afterNodeID err = %v, want ErrInvalidInput", err)
	}
}

func TestSnapshotStore_LimitDefaultsClampAndConcurrentReads(t *testing.T) {
	db, store := openOutboxTestStore(t)
	ctx := context.Background()

	ts := int64(1_700_000_000_000_000)
	runID := mustUUIDv7(t, 901)
	if _, err := store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID,
		ScopeID:          "repo/big",
		Objective:        "limit bounds",
		EffectiveTier:    ports.ExecutionTierStandard,
		OccurredAtUs:     ts,
		ServerEventBytes: []byte("ev"),
	}); err != nil {
		t.Fatalf("CreateRunSummary: %v", err)
	}

	// Bulk-insert 1005 nodes inside one write TX for speed.
	nodeIDs := make([]identity.BinaryUUID, 1005)
	for i := range nodeIDs {
		nodeIDs[i] = mustUUIDv7(t, uint64(1000+i))
	}
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		q := sqlcgen.New(tx)
		for _, nid := range nodeIDs {
			if _, err := q.UpsertNode(ctx, sqlcgen.UpsertNodeParams{
				TenantID:          identity.SoloLocalTenantUUID,
				RunID:             runID,
				NodeID:            nid,
				State:             string(ports.NodeStatePending),
				LastAppliedRunSeq: 1,
				InfraRetries:      0,
				CreatedAtUs:       ts,
				UpdatedAtUs:       ts,
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("bulk UpsertNode: %v", err)
	}

	// limit <= 0 defaults to 200.
	pDefault, err := store.GetSnapshotPage1(ctx, identity.SoloLocalTenantUUID, runID, 0)
	if err != nil {
		t.Fatalf("GetSnapshotPage1(0): %v", err)
	}
	if len(pDefault.Nodes) != ports.DefaultSnapshotPageSize || !pDefault.HasMore {
		t.Fatalf("default limit got len=%d hasMore=%v, want %d true", len(pDefault.Nodes), pDefault.HasMore, ports.DefaultSnapshotPageSize)
	}

	// limit > 1000 clamps to 1000.
	pMax, err := store.GetSnapshotPage1(ctx, identity.SoloLocalTenantUUID, runID, 5000)
	if err != nil {
		t.Fatalf("GetSnapshotPage1(5000): %v", err)
	}
	if len(pMax.Nodes) != ports.MaxSnapshotPageSize || !pMax.HasMore {
		t.Fatalf("max limit got len=%d hasMore=%v, want %d true", len(pMax.Nodes), pMax.HasMore, ports.MaxSnapshotPageSize)
	}

	// Next page gets remaining 5 nodes.
	pRem, err := store.GetSnapshotNextPage(ctx, identity.SoloLocalTenantUUID, runID, pMax.Nodes[len(pMax.Nodes)-1].NodeID, 5000)
	if err != nil {
		t.Fatalf("GetSnapshotNextPage(5000): %v", err)
	}
	if len(pRem.Nodes) != 5 || pRem.HasMore {
		t.Fatalf("remaining got len=%d hasMore=%v, want 5 false", len(pRem.Nodes), pRem.HasMore)
	}

	// pMax + pRem must partition the 1005 nodes with no overlap and no gap.
	allIDs := make([]string, 0, len(pMax.Nodes)+len(pRem.Nodes))
	for _, n := range pMax.Nodes {
		allIDs = append(allIDs, n.NodeID.String())
	}
	for _, n := range pRem.Nodes {
		allIDs = append(allIDs, n.NodeID.String())
	}
	if !slices.IsSorted(allIDs) {
		t.Fatalf("pMax+pRem: combined node_ids not sorted ascending")
	}
	if len(slices.Compact(slices.Clone(allIDs))) != len(allIDs) {
		t.Fatalf("pMax+pRem: duplicate node_ids across pages (keyset overlap)")
	}
	if len(allIDs) != 1005 {
		t.Fatalf("pMax+pRem: total %d nodes, want 1005", len(allIDs))
	}

	// Concurrent snapshot reads alongside write transactions remain consistent.
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			if _, wErr := store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:         identity.SoloLocalTenantUUID,
				RunID:            runID,
				EventID:          mustUUIDv7(t, uint64(3000+i)),
				EventType:        "node.state_changed",
				Payload:          []byte("p"),
				ServerEventBytes: []byte("s"),
				OccurredAtUs:     ts + int64(i+1),
				ReplayRetention:  ports.MinReplayRetention,
				Critical:         true,
				Node: &ports.NodeMutation{
					NodeID: nodeIDs[i],
					State:  ports.NodeStateCompleted,
				},
			}); wErr != nil {
				errCh <- wErr
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			pg, rErr := store.GetSnapshotPage1(ctx, identity.SoloLocalTenantUUID, runID, 100)
			if rErr != nil {
				errCh <- rErr
				return
			}
			if len(pg.Nodes) != 100 || !pg.HasMore || pg.Summary.NextRunSeq < 2 {
				errCh <- errors.New("inconsistent concurrent snapshot page1")
				return
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for cErr := range errCh {
		t.Fatalf("concurrent snapshot read/write error: %v", cErr)
	}
}
