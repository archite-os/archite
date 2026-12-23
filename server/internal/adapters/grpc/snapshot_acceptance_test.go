package grpcserver_test

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"testing"
	"time"

	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	grpcserver "github.com/archite-os/archite/server/internal/adapters/grpc"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc/metadata"
)

func TestAcceptance_SyncRunSnapshotPaginationAndResync(t *testing.T) {
	t.Run("multipage_convergence_and_token_resync_guards", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		startResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: "snap-run-1",
			ScopeId:        "scope-snap",
			Objective:      "snapshot pagination",
		})
		if err != nil {
			t.Fatalf("StartRun: %v", err)
		}
		runID, err := identity.ParseBinaryUUID(startResp.GetRunId())
		if err != nil {
			t.Fatal(err)
		}

		nodeIDs := make([]identity.BinaryUUID, 6)
		for i := range nodeIDs {
			nodeIDs[i] = identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "snap-node-"+strconv.Itoa(i))
		}
		for i := 0; i < 5; i++ {
			env.advance(time.Millisecond)
			if _, err := env.store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:     identity.SoloLocalTenantUUID,
				RunID:        runID,
				EventType:    "node.state_changed",
				Payload:      []byte(`{"ok":true}`),
				OccurredAtUs: env.now().UnixMicro(),
				Node: &ports.NodeMutation{
					NodeID: nodeIDs[i],
					State:  ports.NodeStatePending,
				},
			}); err != nil {
				t.Fatalf("AtomicEmit(node %d): %v", i, err)
			}
		}

		p1, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
			RunId:    runID.String(),
			PageSize: 2,
		})
		if err != nil {
			t.Fatalf("SyncRunSnapshot Page 1: %v", err)
		}
		if p1.GetBaseRunSeq() != 6 || p1.GetSummary().GetLatestRunSeq() != 6 || len(p1.GetNodes()) != 2 || p1.GetNextPageToken() == "" {
			t.Fatalf("unexpected Page 1: base=%d summary=%+v nodes=%d token=%q", p1.GetBaseRunSeq(), p1.GetSummary(), len(p1.GetNodes()), p1.GetNextPageToken())
		}

		// Mutate an existing node and add node[5] concurrently while paging.
		for _, mut := range []struct {
			idx   int
			state ports.NodeState
		}{
			{idx: 4, state: ports.NodeStateCompleted},
			{idx: 5, state: ports.NodeStatePending},
		} {
			env.advance(time.Millisecond)
			if _, err := env.store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:     identity.SoloLocalTenantUUID,
				RunID:        runID,
				EventType:    "node.state_changed",
				Payload:      []byte(`{"ok":true}`),
				OccurredAtUs: env.now().UnixMicro(),
				Node: &ports.NodeMutation{
					NodeID: nodeIDs[mut.idx],
					State:  mut.state,
				},
			}); err != nil {
				t.Fatalf("concurrent AtomicEmit(node %d): %v", mut.idx, err)
			}
		}

		collected := make([]string, 0, 6)
		for _, n := range p1.GetNodes() {
			collected = append(collected, n.GetNodeId())
		}

		token := p1.GetNextPageToken()
		var midWalkToken string
		for token != "" {
			env.advance(30 * time.Second)
			pg, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
				RunId:     runID.String(),
				PageSize:  2,
				PageToken: token,
			})
			if err != nil {
				t.Fatalf("SyncRunSnapshot next page: %v", err)
			}
			if pg.GetBaseRunSeq() != 0 || pg.GetSummary() != nil {
				t.Fatalf("Pages 2..N must omit base_run_seq and summary: base=%d summary=%+v", pg.GetBaseRunSeq(), pg.GetSummary())
			}
			for _, n := range pg.GetNodes() {
				collected = append(collected, n.GetNodeId())
			}
			if midWalkToken == "" && pg.GetNextPageToken() != "" {
				midWalkToken = pg.GetNextPageToken()
			}
			token = pg.GetNextPageToken()
		}

		if !slices.IsSorted(collected) {
			t.Fatalf("snapshot nodes not sorted ascending by node_id: %v", collected)
		}
		if len(slices.Compact(slices.Clone(collected))) != len(collected) {
			t.Fatalf("snapshot walk returned duplicate node_ids: %v", collected)
		}
		// Every node present at base_run_seq=6 (nodeIDs[0..4]) must appear in the walk.
		collectedSet := make(map[string]struct{}, len(collected))
		for _, id := range collected {
			collectedSet[id] = struct{}{}
		}
		for i := 0; i < 5; i++ {
			wantID := nodeIDs[i].String()
			if _, ok := collectedSet[wantID]; !ok {
				t.Fatalf("snapshot walk missing node_id %s (expected among the base 5)", wantID)
			}
		}
		replayEvents, err := env.store.ReplayAfter(ctx, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			AfterRunSeq: p1.GetBaseRunSeq(),
			Limit:       10,
		})
		if err != nil {
			t.Fatalf("ReplayAfter(base_run_seq=%d): %v", p1.GetBaseRunSeq(), err)
		}
		if len(replayEvents) != 2 || replayEvents[0].RunSeq != 7 || replayEvents[1].RunSeq != 8 {
			t.Fatalf("expected post-base_run_seq events [7,8], got %+v", replayEvents)
		}

		// Multi-hop token inherits Page 1 issued_at_us, so advancing past 120s total expires midWalkToken.
		if midWalkToken == "" {
			t.Fatal("expected midWalkToken from multi-page snapshot")
		}
		env.advance(61 * time.Second)
		assertSnapshotResyncRequired(t, env.client, ctx, "expired_gt_120s", runID.String(), midWalkToken)

		// Fresh Page 1 token for tamper, malformed, cross-operator, and cross-run checks.
		opA := identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "operator:snap-a").String()
		opB := identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "operator:snap-b").String()
		ctxOpA := metadata.NewOutgoingContext(ctx, metadata.Pairs(grpcserver.MetadataOperatorID, opA))
		ctxOpB := metadata.NewOutgoingContext(ctx, metadata.Pairs(grpcserver.MetadataOperatorID, opB))

		freshP1, err := env.client.SyncRunSnapshot(ctxOpA, &architev1.SyncRunSnapshotRequest{
			RunId:    runID.String(),
			PageSize: 2,
		})
		if err != nil {
			t.Fatalf("fresh Page 1 (opA): %v", err)
		}
		freshTok := freshP1.GetNextPageToken()

		tampered := flipTokenChar(freshTok[0]) + freshTok[1:]
		assertSnapshotResyncRequired(t, env.client, ctxOpA, "tampered_token", runID.String(), tampered)
		assertSnapshotResyncRequired(t, env.client, ctxOpA, "malformed_token", runID.String(), "not-valid-base64!")
		assertSnapshotResyncRequired(t, env.client, ctxOpB, "cross_operator", runID.String(), freshTok)

		otherRunResp, err := env.client.StartRun(ctxOpA, &architev1.StartRunRequest{
			IdempotencyKey: "snap-other-run",
			ScopeId:        "scope-snap",
			Objective:      "other run",
		})
		if err != nil {
			t.Fatalf("StartRun(other): %v", err)
		}
		assertSnapshotResyncRequired(t, env.client, ctxOpA, "cross_run", otherRunResp.GetRunId(), freshTok)
	})

	t.Run("out_of_retention_token_requires_resync", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		// Emit seq=1 at T - 4m30s (retain_until = T + 30s), walk Page 1 at T, purge at T + 31s.
		env.advance(5 * time.Minute)
		tRetainBase := env.now()
		env.clock.Store(tRetainBase.Add(-4*time.Minute - 30*time.Second).UnixMicro())
		retRunResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: "snap-retention-run",
			ScopeId:        "scope-snap-ret",
			Objective:      "retention check",
		})
		if err != nil {
			t.Fatalf("StartRun(retention): %v", err)
		}
		retRunID, err := identity.ParseBinaryUUID(retRunResp.GetRunId())
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 3; i++ {
			if _, err := env.store.UpsertNode(ctx, ports.UpsertNodeParams{
				TenantID:          identity.SoloLocalTenantUUID,
				RunID:             retRunID,
				NodeID:            identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "ret-node-"+strconv.Itoa(i)),
				State:             ports.NodeStatePending,
				LastAppliedRunSeq: 1,
				CreatedAtUs:       tRetainBase.UnixMicro(),
			}); err != nil {
				t.Fatalf("UpsertNode(ret %d): %v", i, err)
			}
		}

		env.clock.Store(tRetainBase.UnixMicro())
		retP1, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
			RunId:    retRunID.String(),
			PageSize: 1,
		})
		if err != nil {
			t.Fatalf("SyncRunSnapshot(ret P1): %v", err)
		}
		if retP1.GetNextPageToken() == "" {
			t.Fatal("expected non-empty NextPageToken from retP1 (PageSize=1 on 3-node run)")
		}

		env.clock.Store(tRetainBase.Add(31 * time.Second).UnixMicro())
		purgeStats, err := env.purger.PurgeOnce(ctx)
		if err != nil {
			t.Fatalf("PurgeOnce(retention): %v", err)
		}
		if purgeStats.ReplayDeleted == 0 {
			t.Fatal("expected seq=1 replay row to be purged")
		}
		env.advance(time.Second)
		assertSnapshotResyncRequired(t, env.client, ctx, "out_of_retention", retRunID.String(), retP1.GetNextPageToken())
	})

	t.Run("page_size_default_and_max_clamping", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		boundsRunResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: "snap-bounds-run",
			ScopeId:        "scope-snap-bounds",
			Objective:      "page_size bounds",
		})
		if err != nil {
			t.Fatalf("StartRun(bounds): %v", err)
		}
		boundsRunID, err := identity.ParseBinaryUUID(boundsRunResp.GetRunId())
		if err != nil {
			t.Fatal(err)
		}
		tsUs := env.now().UnixMicro()
		if err := env.db.WithWriteTx(ctx, func(txCtx context.Context, tx *sql.Tx) error {
			stmt, err := tx.PrepareContext(txCtx, `INSERT INTO nodes (tenant_id, run_id, node_id, state, last_applied_run_seq, infra_retries, created_at_us, updated_at_us) VALUES (?, ?, ?, 'pending', 1, 0, ?, ?)`)
			if err != nil {
				return err
			}
			defer func() { _ = stmt.Close() }()
			for i := 0; i < 1005; i++ {
				nid := identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "bounds-node-"+strconv.Itoa(i))
				if _, err := stmt.ExecContext(txCtx, identity.SoloLocalTenantUUID, boundsRunID, nid, tsUs, tsUs); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("bulk insert 1005 nodes: %v", err)
		}

		defPage, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
			RunId:    boundsRunID.String(),
			PageSize: 0,
		})
		if err != nil {
			t.Fatalf("SyncRunSnapshot(default page_size): %v", err)
		}
		if len(defPage.GetNodes()) != ports.DefaultSnapshotPageSize || defPage.GetNextPageToken() == "" {
			t.Fatalf("default page_size got %d nodes (token=%q), want %d", len(defPage.GetNodes()), defPage.GetNextPageToken(), ports.DefaultSnapshotPageSize)
		}

		maxP1, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
			RunId:    boundsRunID.String(),
			PageSize: 5000,
		})
		if err != nil {
			t.Fatalf("SyncRunSnapshot(max page_size): %v", err)
		}
		if len(maxP1.GetNodes()) != ports.MaxSnapshotPageSize || maxP1.GetNextPageToken() == "" {
			t.Fatalf("clamped max page_size got %d nodes (token=%q), want %d", len(maxP1.GetNodes()), maxP1.GetNextPageToken(), ports.MaxSnapshotPageSize)
		}

		maxP2, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
			RunId:     boundsRunID.String(),
			PageSize:  5000,
			PageToken: maxP1.GetNextPageToken(),
		})
		if err != nil {
			t.Fatalf("SyncRunSnapshot(max page 2): %v", err)
		}
		if len(maxP2.GetNodes()) != 5 || maxP2.GetNextPageToken() != "" {
			t.Fatalf("max page 2 got %d nodes (token=%q), want 5 and empty token", len(maxP2.GetNodes()), maxP2.GetNextPageToken())
		}

		// Keyset boundary: maxP1+maxP2 must partition the 1005 nodes exactly —
		// sorted, no duplicates, no overlap, no gap.
		allMaxIDs := make([]string, 0, len(maxP1.GetNodes())+len(maxP2.GetNodes()))
		for _, n := range maxP1.GetNodes() {
			allMaxIDs = append(allMaxIDs, n.GetNodeId())
		}
		for _, n := range maxP2.GetNodes() {
			allMaxIDs = append(allMaxIDs, n.GetNodeId())
		}
		if !slices.IsSorted(allMaxIDs) {
			t.Fatalf("keyset boundary: combined node_ids not sorted ascending: %v", allMaxIDs)
		}
		if len(slices.Compact(slices.Clone(allMaxIDs))) != len(allMaxIDs) {
			t.Fatalf("keyset boundary: duplicate node_ids across pages (overlap): %v", allMaxIDs)
		}
		if want := ports.MaxSnapshotPageSize + 5; len(allMaxIDs) != want {
			t.Fatalf("keyset boundary: got %d nodes across maxP1+maxP2, want %d (MaxSnapshotPageSize + 5)", len(allMaxIDs), want)
		}
	})
}
