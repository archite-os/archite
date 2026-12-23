package grpcserver

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/sqlcgen"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type snapshotTestEnv struct {
	db     *sqlite.DB
	store  *sqlite.ControlPlaneStore
	client architev1.ArchiteuthisServiceClient
	clock  *atomic.Int64
}

func startSnapshotTestServer(t *testing.T, pageTokenKey []byte) *snapshotTestEnv {
	t.Helper()

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "core.db")
	sockPath := filepath.Join(dir, "archite.sock")

	ctx, cancel := context.WithCancel(t.Context())
	db, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		cancel()
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close: %v", err)
		}
	})
	if err := migrations.Migrate(ctx, db); err != nil {
		cancel()
		t.Fatalf("migrations.Migrate: %v", err)
	}
	if err := migrations.SeedSystemTenants(ctx, db); err != nil {
		cancel()
		t.Fatalf("migrations.SeedSystemTenants: %v", err)
	}

	store := sqlite.NewControlPlaneStore(db)
	var clock atomic.Int64
	clock.Store(1_700_000_000_000_000)

	lis, err := Open(ctx, sockPath)
	if err != nil {
		cancel()
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := lis.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("lis.Close: %v", err)
		}
	})

	srv := New(Config{
		Version:           "test-snapshot",
		ShutdownTimeout:   5 * time.Second,
		ReadyCheck:        db.PingContext,
		ControlPlaneStore: store,
		SnapshotStore:     store,
		PageTokenKey:      pageTokenKey,
		Clock: func() time.Time {
			return time.UnixMicro(clock.Load()).UTC()
		},
	}, obs.New(obs.Config{Level: slog.LevelError, Writer: io.Discard}))

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ctx, lis.NetListener())
	}()
	t.Cleanup(func() {
		cancel()
		waitServeErr(t, serveErr)
	})

	conn, err := grpc.NewClient(
		"unix://"+sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("conn.Close: %v", err)
		}
	})

	return &snapshotTestEnv{
		db:     db,
		store:  store,
		client: architev1.NewArchiteuthisServiceClient(conn),
		clock:  &clock,
	}
}

func TestSyncRunSnapshot_MultiPageConvergenceConcurrentMutationsAndTTL(t *testing.T) {
	key := bytes.Repeat([]byte{0x7f}, 32)
	env := startSnapshotTestServer(t, key)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Create run via StartRun (seq=1) and seed 5 nodes (seq=2..6).
	startResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "snap-start-1",
		ScopeId:        "repo/snap",
		Objective:      "converge snapshot",
	}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	runID, err := identity.ParseBinaryUUID(startResp.GetRunId())
	if err != nil {
		t.Fatalf("ParseBinaryUUID: %v", err)
	}

	nodeIDs := make([]identity.BinaryUUID, 5)
	for i := range nodeIDs {
		nodeIDs[i] = mustTestUUIDv7(t, int64(100+i))
	}
	slices.SortFunc(nodeIDs, func(a, b identity.BinaryUUID) int {
		return slices.Compare(a[:], b[:])
	})

	for i, nid := range nodeIDs {
		if _, err := env.store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:         identity.SoloLocalTenantUUID,
			RunID:            runID,
			EventID:          mustTestUUIDv7(t, int64(200+i)),
			EventType:        "node.upserted",
			Payload:          []byte("node-init"),
			ServerEventBytes: []byte("node-init"),
			OccurredAtUs:     env.clock.Load() + int64(i+1),
			ReplayRetention:  ports.MinReplayRetention,
			Node: &ports.NodeMutation{
				NodeID:       nid,
				State:        ports.NodeStatePending,
				InfraRetries: 0,
			},
		}); err != nil {
			t.Fatalf("AtomicEmit seed node[%d]: %v", i, err)
		}
	}

	// Page 1 at t=0: base_run_seq=6, Summary present, 2 nodes returned.
	p1, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:    runID.String(),
		PageSize: 2,
	})
	if err != nil {
		t.Fatalf("SyncRunSnapshot page 1: %v", err)
	}
	if p1.GetBaseRunSeq() != 6 || p1.GetSummary() == nil || p1.GetSummary().GetLatestRunSeq() != 6 {
		t.Fatalf("page 1 summary/base_run_seq = (%d, %+v), want base=6", p1.GetBaseRunSeq(), p1.GetSummary())
	}
	if len(p1.GetNodes()) != 2 || p1.GetNextPageToken() == "" {
		t.Fatalf("page 1 nodes=%d token=%q", len(p1.GetNodes()), p1.GetNextPageToken())
	}
	for _, n := range p1.GetNodes() {
		if n.GetNodeId() == nodeIDs[0].String() {
			if got := n.GetState(); got != architev1.NodeState_NODE_STATE_PENDING {
				t.Fatalf("page 1 node[0] state = %v, want NODE_STATE_PENDING (before seq=7 mutation)", got)
			}
		}
	}

	// Concurrent mutations AFTER Page 1:
	// - node[0] (already on Page 1) transitions to COMPLETED at seq=7
	// - node[4] (on Page 3) transitions to RUNNING at seq=8
	for idx, st := range []struct {
		node  identity.BinaryUUID
		state ports.NodeState
		evID  int64
	}{
		{nodeIDs[0], ports.NodeStateCompleted, 301},
		{nodeIDs[4], ports.NodeStateRunning, 302},
	} {
		if _, err := env.store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:         identity.SoloLocalTenantUUID,
			RunID:            runID,
			EventID:          mustTestUUIDv7(t, st.evID),
			EventType:        "node.state_changed",
			Payload:          []byte(string(st.state)),
			ServerEventBytes: []byte(string(st.state)),
			OccurredAtUs:     env.clock.Load() + 100 + int64(idx),
			ReplayRetention:  ports.MinReplayRetention,
			Node: &ports.NodeMutation{
				NodeID:       st.node,
				State:        st.state,
				InfraRetries: 1,
			},
		}); err != nil {
			t.Fatalf("concurrent AtomicEmit[%d]: %v", idx, err)
		}
	}

	// Advance clock by 61s (< 120s TTL): Page 2 succeeds, omits summary & base_run_seq,
	// and preserves pinned base_run_seq=6 & issued_at_us from Page 1 in its NextPageToken.
	env.clock.Add(int64(61 * time.Second / time.Microsecond))
	p2, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:     runID.String(),
		PageSize:  2,
		PageToken: p1.GetNextPageToken(),
	})
	if err != nil {
		t.Fatalf("SyncRunSnapshot page 2: %v", err)
	}
	if p2.GetBaseRunSeq() != 0 || p2.GetSummary() != nil {
		t.Fatalf("page 2 must omit base_run_seq and summary, got (%d, %+v)", p2.GetBaseRunSeq(), p2.GetSummary())
	}
	if len(p2.GetNodes()) != 2 || p2.GetNextPageToken() == "" {
		t.Fatalf("page 2 nodes=%d token=%q", len(p2.GetNodes()), p2.GetNextPageToken())
	}

	// Walk Page 3 while still inside 120s TTL (at +119s from Page 1) to verify convergence.
	env.clock.Add(int64(58 * time.Second / time.Microsecond))
	p3, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:     runID.String(),
		PageSize:  2,
		PageToken: p2.GetNextPageToken(),
	})
	if err != nil {
		t.Fatalf("SyncRunSnapshot page 3: %v", err)
	}
	if p3.GetBaseRunSeq() != 0 || p3.GetSummary() != nil || p3.GetNextPageToken() != "" {
		t.Fatalf("page 3 unexpected metadata: base=%d summary=%+v next=%q", p3.GetBaseRunSeq(), p3.GetSummary(), p3.GetNextPageToken())
	}
	if len(p3.GetNodes()) != 1 || p3.GetNodes()[0].GetNodeId() != nodeIDs[4].String() {
		t.Fatalf("page 3 nodes = %+v, want [%s]", p3.GetNodes(), nodeIDs[4])
	}
	// Pages 2..N read nodes live (no base_run_seq filter); nodeIDs[4] was mutated to RUNNING at seq=8.
	if got := p3.GetNodes()[0].GetState(); got != architev1.NodeState_NODE_STATE_RUNNING {
		t.Fatalf("page 3 node[4] state = %v, want NODE_STATE_RUNNING (live read after seq=8 mutation)", got)
	}
	if got := p3.GetNodes()[0].GetLastAppliedRunSeq(); got != 8 {
		t.Fatalf("page 3 node[4] last_applied_run_seq = %d, want 8 (live read after seq=8 mutation)", got)
	}

	// Verify all 5 nodes collected in strict ascending order without gaps or duplicates.
	collected := make([]string, 0, 5)
	for _, n := range append(append(p1.GetNodes(), p2.GetNodes()...), p3.GetNodes()...) {
		collected = append(collected, n.GetNodeId())
	}
	for i, want := range nodeIDs {
		if collected[i] != want.String() {
			t.Fatalf("collected[%d] = %s, want %s", i, collected[i], want.String())
		}
	}

	// Replay from pinned base_run_seq (6) covers every concurrent mutation since Page 1 (seqs 7 and 8).
	delta, err := env.store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		AfterRunSeq: p1.GetBaseRunSeq(),
		Limit:       10,
	})
	if err != nil || len(delta) != 2 || delta[0].RunSeq != 7 || delta[1].RunSeq != 8 {
		t.Fatalf("ReplayAfter(base_run_seq=%d) = (%+v, %v), want seqs [7, 8]", p1.GetBaseRunSeq(), delta, err)
	}

	// Now advance clock by 2 more seconds (+121s since Page 1, only +60s since Page 2):
	// Page 2's token MUST fail as expired because issued_at_us was preserved from Page 1.
	env.clock.Add(int64(2 * time.Second / time.Microsecond))
	_, expErr := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:     runID.String(),
		PageSize:  2,
		PageToken: p2.GetNextPageToken(),
	})
	assertResyncRequired(t, expErr, "expired across multi-page walk")
}

func TestSyncRunSnapshot_PageSizeBoundsAndResyncRequiredErrors(t *testing.T) {
	// Also verify ephemeral CSPRNG key generation when PageTokenKey is nil.
	env := startSnapshotTestServer(t, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Create 2 runs under SoloLocal and 1 foreign run under PlatformTenantUUID.
	r1Resp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "bounds-r1",
		ScopeId:        "repo/bounds",
		Objective:      "page size bounds",
	}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("StartRun r1: %v", err)
	}
	run1, err := identity.ParseBinaryUUID(r1Resp.GetRunId())
	if err != nil {
		t.Fatalf("parse run1: %v", err)
	}
	r2Resp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "bounds-r2",
		ScopeId:        "repo/bounds",
		Objective:      "other run",
	})
	if err != nil {
		t.Fatalf("StartRun r2: %v", err)
	}
	run2, err := identity.ParseBinaryUUID(r2Resp.GetRunId())
	if err != nil {
		t.Fatalf("parse run2: %v", err)
	}

	foreignRunID := mustTestUUIDv7(t, 401)
	if _, err := env.store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:         identity.PlatformTenantUUID,
		RunID:            foreignRunID,
		ScopeID:          "repo/foreign",
		Objective:        "foreign",
		EffectiveTier:    ports.ExecutionTierStandard,
		OccurredAtUs:     env.clock.Load(),
		ServerEventBytes: []byte("foreign"),
	}); err != nil {
		t.Fatalf("CreateRunSummary foreign: %v", err)
	}

	// Bulk-insert 1005 nodes into run1 inside one write TX.
	ts := env.clock.Load()
	if err := env.db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		q := sqlcgen.New(tx)
		for i := 0; i < 1005; i++ {
			nid := mustTestUUIDv7(t, int64(500+i))
			if _, err := q.UpsertNode(ctx, sqlcgen.UpsertNodeParams{
				TenantID:          identity.SoloLocalTenantUUID,
				RunID:             run1,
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

	// page_size <= 0 defaults to 200.
	pDef, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:    run1.String(),
		PageSize: 0,
	})
	if err != nil {
		t.Fatalf("SyncRunSnapshot(page_size=0): %v", err)
	}
	if len(pDef.GetNodes()) != ports.DefaultSnapshotPageSize || pDef.GetNextPageToken() == "" {
		t.Fatalf("default page_size len=%d token=%q, want 200", len(pDef.GetNodes()), pDef.GetNextPageToken())
	}

	// page_size > 1000 clamps to 1000.
	pMax, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:    run1.String(),
		PageSize: 9999,
	})
	if err != nil {
		t.Fatalf("SyncRunSnapshot(page_size=9999): %v", err)
	}
	if len(pMax.GetNodes()) != ports.MaxSnapshotPageSize || pMax.GetNextPageToken() == "" {
		t.Fatalf("clamped page_size len=%d token=%q, want 1000", len(pMax.GetNodes()), pMax.GetNextPageToken())
	}

	// Invalid run_id -> InvalidArgument; foreign/missing run -> NotFound.
	if _, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{RunId: "bad-uuid"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad run_id code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{RunId: foreignRunID.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("foreign run code = %v, want NotFound", status.Code(err))
	}

	validTok := pDef.GetNextPageToken()

	// Malformed and tampered tokens -> ERROR_CODE_RESYNC_REQUIRED.
	_, malErr := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:     run1.String(),
		PageToken: "not-valid-base64!!!",
	})
	assertResyncRequired(t, malErr, "malformed token")

	rawTok, err := base64.RawURLEncoding.Strict().DecodeString(validTok)
	if err != nil {
		t.Fatalf("decode validTok: %v", err)
	}
	rawTok[len(rawTok)-1] ^= 0x01
	_, tampErr := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:     run1.String(),
		PageToken: base64.RawURLEncoding.EncodeToString(rawTok),
	})
	assertResyncRequired(t, tampErr, "tampered token")

	// Cross-run token -> ERROR_CODE_RESYNC_REQUIRED.
	_, crossRunErr := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:     run2.String(),
		PageToken: validTok,
	})
	assertResyncRequired(t, crossRunErr, "cross-run token")

	// Cross-operator token via x-archite-operator-id metadata -> ERROR_CODE_RESYNC_REQUIRED.
	otherOp := mustTestOperatorID(t, "99999")
	otherOpCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs(MetadataOperatorID, otherOp.String()))
	_, crossOpErr := env.client.SyncRunSnapshot(otherOpCtx, &architev1.SyncRunSnapshotRequest{
		RunId:     run1.String(),
		PageToken: validTok,
	})
	assertResyncRequired(t, crossOpErr, "cross-operator token")

	// Future issued_at_us (clock moved backward) -> ERROR_CODE_RESYNC_REQUIRED.
	env.clock.Add(-1000)
	_, futureErr := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:     run1.String(),
		PageToken: validTok,
	})
	assertResyncRequired(t, futureErr, "future issued_at_us")
	env.clock.Add(1000)

	// Out-of-retention (base_run_seq < min_retained_run_seq) -> ERROR_CODE_RESYNC_REQUIRED.
	if got := pDef.GetBaseRunSeq(); got != 1 {
		t.Fatalf("pDef.GetBaseRunSeq() = %d, want 1; out-of-retention test relies on base_run_seq < min_retained (5)", got)
	}
	if err := env.db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := sqlcgen.New(tx).AdvanceMinRetainedRunSeq(ctx, sqlcgen.AdvanceMinRetainedRunSeqParams{
			MinRetainedRunSeq: 5,
			TenantID:          identity.SoloLocalTenantUUID,
			RunID:             run1,
		})
		return err
	}); err != nil {
		t.Fatalf("AdvanceMinRetainedRunSeq: %v", err)
	}
	_, retErr := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:     run1.String(),
		PageToken: validTok,
	})
	assertResyncRequired(t, retErr, "out-of-retention token")
}

func TestSyncRunSnapshot_CrossTenantAndEphemeralKeyRestart(t *testing.T) {
	key := bytes.Repeat([]byte{0x11}, 32)
	env1 := startSnapshotTestServer(t, nil)
	env2 := startSnapshotTestServer(t, nil)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Seed 2 runs on env1 with 3 nodes so Page 1 emits NextPageToken.
	startResp, err := env1.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "ephem-1",
		ScopeId:        "repo/ephem",
		Objective:      "ephemeral key",
	}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	runID, err := identity.ParseBinaryUUID(startResp.GetRunId())
	if err != nil {
		t.Fatalf("ParseBinaryUUID: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := env1.store.UpsertNode(ctx, ports.UpsertNodeParams{
			TenantID:          identity.SoloLocalTenantUUID,
			RunID:             runID,
			NodeID:            mustTestUUIDv7(t, int64(800+i)),
			State:             ports.NodeStatePending,
			LastAppliedRunSeq: 1,
			CreatedAtUs:       env1.clock.Load(),
			UpdatedAtUs:       env1.clock.Load(),
		}); err != nil {
			t.Fatalf("UpsertNode: %v", err)
		}
	}

	p1, err := env1.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:    runID.String(),
		PageSize: 1,
	})
	if err != nil || p1.GetNextPageToken() == "" {
		t.Fatalf("env1 Page 1 = (%+v, %v)", p1, err)
	}

	// Token from env1 (ephemeral key A) sent to env2 (ephemeral key B) -> ERROR_CODE_RESYNC_REQUIRED.
	_, crossBootErr := env2.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:     runID.String(),
		PageSize:  1,
		PageToken: p1.GetNextPageToken(),
	}, grpc.WaitForReady(true))
	assertResyncRequired(t, crossBootErr, "ephemeral key rotation across server restart")

	// Cross-tenant token rejection via direct architeuthisServer handler call.
	codec, err := newSnapshotPageTokenCodec(key)
	if err != nil {
		t.Fatalf("codec: %v", err)
	}
	op := mustTestOperatorID(t, "1000")
	otherTenant, err := identity.ParseTenantID(identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "tenant:other-test").String())
	if err != nil {
		t.Fatalf("ParseTenantID: %v", err)
	}
	foreignTok, err := codec.Sign(otherTenant, op, runID, 1, mustTestUUIDv7(t, 800), env1.clock.Load())
	if err != nil {
		t.Fatalf("Sign foreign tenant token: %v", err)
	}
	srvDirect := &architeuthisServer{
		snapshotStore: env1.store,
		pageTokenKey:  key,
		now:           func() time.Time { return time.UnixMicro(env1.clock.Load()).UTC() },
	}
	callCtx := identity.WithPrincipal(ctx, identity.Principal{
		TenantID:   identity.SoloLocalTenantUUID,
		OperatorID: op,
	})
	_, crossTenantErr := srvDirect.SyncRunSnapshot(callCtx, &architev1.SyncRunSnapshotRequest{
		RunId:     runID.String(),
		PageToken: foreignTok,
	})
	assertResyncRequired(t, crossTenantErr, "cross-tenant token")
}
