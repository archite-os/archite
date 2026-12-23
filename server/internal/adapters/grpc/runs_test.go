package grpcserver

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/adapters/eventbus"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type runTestEnv struct {
	db     *sqlite.DB
	store  *sqlite.ControlPlaneStore
	bus    *eventbus.Bus
	client architev1.ArchiteuthisServiceClient
	clock  *atomic.Int64
	wake   *atomic.Int32
}

func startRunTestServer(t *testing.T, maxOutboxPending int64, storeOpts ...sqlite.ControlPlaneOption) *runTestEnv {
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

	store := sqlite.NewControlPlaneStoreWithOptions(db, storeOpts...)
	var wake atomic.Int32
	store.SetOutboxWakeup(func() { wake.Add(1) })

	bus := eventbus.New(eventbus.Config{BufferSize: 16})
	t.Cleanup(func() { _ = bus.Close() })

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
		Version:           "test-run-control",
		ShutdownTimeout:   5 * time.Second,
		ReadyCheck:        db.PingContext,
		ControlPlaneStore: store,
		ReplayRetention:   ports.MinReplayRetention,
		MaxOutboxPending:  maxOutboxPending,
		EventBus:          bus,
		IdempotencyStore:  store,
		RunControlStore:   store,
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

	return &runTestEnv{
		db:     db,
		store:  store,
		bus:    bus,
		client: architev1.NewArchiteuthisServiceClient(conn),
		clock:  &clock,
		wake:   &wake,
	}
}

func TestUnaryRunAPIs_FullLifecycleOverUnixSocket(t *testing.T) {
	env := startRunTestServer(t, 64)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// 1. StartRun with EXECUTION_TIER_UNSPECIFIED resolves to STANDARD, emits QUEUED run_seq=1.
	startReq := &architev1.StartRunRequest{
		IdempotencyKey: "start-1",
		ScopeId:        "repo/api",
		Objective:      "build run apis",
		RequestedTier:  architev1.ExecutionTier_EXECUTION_TIER_UNSPECIFIED,
	}
	startResp, err := env.client.StartRun(ctx, startReq, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	if startResp.GetState() != architev1.RunState_RUN_STATE_QUEUED ||
		startResp.GetEffectiveTier() != architev1.ExecutionTier_EXECUTION_TIER_STANDARD ||
		startResp.GetCreatedAtRunSeq() != 1 {
		t.Fatalf("unexpected StartRunResponse: %+v", startResp)
	}
	runID1, err := identity.ParseBinaryUUID(startResp.GetRunId())
	if err != nil {
		t.Fatalf("invalid returned run_id %q: %v", startResp.GetRunId(), err)
	}
	if env.wake.Load() != 1 {
		t.Fatalf("outbox wakeup = %d, want 1", env.wake.Load())
	}

	// Verify outbox + replay event at run_seq=1.
	replayed1, err := env.store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID1,
		AfterRunSeq: 0,
		Limit:       10,
	})
	if err != nil || len(replayed1) != 1 {
		t.Fatalf("ReplayAfter start = (%d, %v), want 1", len(replayed1), err)
	}
	var pbEv1 architev1.ServerEvent
	if err := proto.Unmarshal(replayed1[0].Payload, &pbEv1); err != nil {
		t.Fatalf("proto.Unmarshal ServerEvent: %v", err)
	}
	if pbEv1.GetRunSeq() != 1 ||
		pbEv1.GetRunState().GetState() != architev1.RunState_RUN_STATE_QUEUED ||
		pbEv1.GetRunState().GetPreviousState() != architev1.RunState_RUN_STATE_UNSPECIFIED {
		t.Fatalf("unexpected ServerEvent[1]: %+v", &pbEv1)
	}

	// 2. Idempotent StartRun replay returns identical response without duplicate run or wakeup.
	replayStart, err := env.client.StartRun(ctx, startReq)
	if err != nil {
		t.Fatalf("StartRun replay: %v", err)
	}
	if !proto.Equal(startResp, replayStart) || env.wake.Load() != 1 {
		t.Fatalf("StartRun replay mismatch: resp=%+v wake=%d", replayStart, env.wake.Load())
	}

	// 3. Same key with differing objective -> ERROR_CODE_IDEMPOTENCY_CONFLICT.
	_, conflictErr := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "start-1",
		ScopeId:        "repo/api",
		Objective:      "tampered",
	})
	if !architeerr.HasReason(conflictErr, architeerr.ReasonIdempotencyConflict) {
		t.Fatalf("conflictErr = %v, want ERROR_CODE_IDEMPOTENCY_CONFLICT", conflictErr)
	}

	// 4. Platform tenant claim rejected with ERROR_CODE_PLATFORM_TENANT_FORBIDDEN.
	platCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs(MetadataTenantID, identity.PlatformTenantUUID.String()))
	if _, err := env.client.GetRunStatus(platCtx, &architev1.GetRunStatusRequest{RunId: runID1.String()}); !architeerr.HasReason(err, architeerr.ReasonPlatformTenantForbidden) {
		t.Fatalf("platform GetRunStatus err = %v, want ERROR_CODE_PLATFORM_TENANT_FORBIDDEN", err)
	}

	// 5. GetRunStatus returns RunSummary with latest_run_seq=1 and enforces cross-tenant NOT_FOUND.
	statusResp, err := env.client.GetRunStatus(ctx, &architev1.GetRunStatusRequest{RunId: runID1.String()})
	if err != nil {
		t.Fatalf("GetRunStatus: %v", err)
	}
	if statusResp.GetSummary().GetLatestRunSeq() != 1 ||
		statusResp.GetSummary().GetState() != architev1.RunState_RUN_STATE_QUEUED ||
		statusResp.GetSummary().GetScopeId() != "repo/api" ||
		statusResp.GetSummary().GetObjective() != "build run apis" {
		t.Fatalf("unexpected GetRunStatusResponse: %+v", statusResp)
	}

	foreignID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	if _, err := env.store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:         identity.PlatformTenantUUID,
		RunID:            foreignID,
		ScopeID:          "repo/api",
		Objective:        "foreign",
		EffectiveTier:    ports.ExecutionTierStandard,
		OccurredAtUs:     env.clock.Load(),
		ServerEventBytes: []byte("foreign"),
	}); err != nil {
		t.Fatalf("create foreign run: %v", err)
	}
	if _, err := env.client.GetRunStatus(ctx, &architev1.GetRunStatusRequest{RunId: foreignID.String()}); status.Code(err) != codes.NotFound {
		t.Fatalf("cross-tenant GetRunStatus code = %v, want NotFound", status.Code(err))
	}
	if _, err := env.client.GetRunStatus(ctx, &architev1.GetRunStatusRequest{RunId: "not-a-uuid"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid run_id GetRunStatus code = %v, want InvalidArgument", status.Code(err))
	}

	// 6. Seed additional runs for ListRuns keyset pagination and filters (including legacy status fallback).
	env.clock.Add(1000)
	startResp2, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "start-2",
		ScopeId:        "repo/ui",
		Objective:      "ui task",
		RequestedTier:  architev1.ExecutionTier_EXECUTION_TIER_STANDARD,
	})
	if err != nil {
		t.Fatalf("StartRun #2: %v", err)
	}
	env.clock.Add(1000)
	startResp3, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "start-3",
		ScopeId:        "repo/api",
		Objective:      "api task 2",
	})
	if err != nil {
		t.Fatalf("StartRun #3: %v", err)
	}

	legCompletedID, err := identity.NewUUIDv7At(time.UnixMicro(env.clock.Load() + 500).UTC())
	if err != nil {
		t.Fatalf("NewUUIDv7At: %v", err)
	}
	if _, err := env.store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       legCompletedID,
		Status:      ports.RunStatusCompleted,
		NextRunSeq:  5,
		CreatedAtUs: env.clock.Load() + 500,
	}); err != nil {
		t.Fatalf("CreateRun legacy completed: %v", err)
	}

	legStatus, err := env.client.GetRunStatus(ctx, &architev1.GetRunStatusRequest{RunId: legCompletedID.String()})
	if err != nil {
		t.Fatalf("GetRunStatus legacy: %v", err)
	}
	if legStatus.GetSummary().GetState() != architev1.RunState_RUN_STATE_COMPLETED || legStatus.GetSummary().GetLatestRunSeq() != 4 {
		t.Fatalf("legacy GetRunStatus = %+v, want COMPLETED latest_run_seq=4", legStatus.GetSummary())
	}

	// ListRuns page_size=2 across all 4 SoloLocal runs.
	var listedIDs []string
	pageToken := ""
	for {
		tierStd := architev1.ExecutionTier_EXECUTION_TIER_STANDARD
		lr, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{
			TierFilter: &tierStd,
			PageSize:   2,
			PageToken:  pageToken,
		})
		if err != nil {
			t.Fatalf("ListRuns: %v", err)
		}
		for _, r := range lr.GetRuns() {
			listedIDs = append(listedIDs, r.GetRunId())
		}
		if lr.GetNextPageToken() == "" {
			break
		}
		pageToken = lr.GetNextPageToken()
	}
	if len(listedIDs) != 4 ||
		listedIDs[0] != legCompletedID.String() ||
		listedIDs[1] != startResp3.GetRunId() ||
		listedIDs[2] != startResp2.GetRunId() ||
		listedIDs[3] != startResp.GetRunId() {
		t.Fatalf("ListRuns order = %v", listedIDs)
	}

	// ListRuns scope_id + states[] filter.
	filteredResp, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{
		ScopeId: "repo/api",
		States:  []architev1.RunState{architev1.RunState_RUN_STATE_QUEUED},
	})
	if err != nil || len(filteredResp.GetRuns()) != 2 {
		t.Fatalf("ListRuns filtered = (%d, %v), want 2", len(filteredResp.GetRuns()), err)
	}

	// ListRuns rejects explicit EXECUTION_TIER_UNSPECIFIED, RUN_STATE_UNSPECIFIED, and bad page_token.
	tierUnspec := architev1.ExecutionTier_EXECUTION_TIER_UNSPECIFIED
	if _, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{TierFilter: &tierUnspec}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ListRuns(tier=UNSPECIFIED) code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{States: []architev1.RunState{architev1.RunState_RUN_STATE_UNSPECIFIED}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ListRuns(states=[UNSPECIFIED]) code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{PageToken: "bad-token"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ListRuns(bad page_token) code = %v, want InvalidArgument", status.Code(err))
	}

	// 7. CancelRun non-terminal QUEUED -> CANCELLED at monotonic run_seq=2.
	env.clock.Add(1000)
	cancelResp, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
		IdempotencyKey: "cancel-1",
		RunId:          runID1.String(),
		Reason:         "operator requested stop",
	})
	if err != nil {
		t.Fatalf("CancelRun: %v", err)
	}
	if cancelResp.GetState() != architev1.RunState_RUN_STATE_CANCELLED || cancelResp.GetSettledAtRunSeq() != 2 {
		t.Fatalf("CancelRunResponse = %+v, want {CANCELLED, 2}", cancelResp)
	}
	// Wakeup contract: every event-emitting write fires exactly one wakeup.
	// Here: StartRun #1 + StartRun #2 + StartRun #3 (3) + foreign CreateRunSummary (1)
	// + CancelRun #1 (1) = 5. CancelRun #2 (idempotent CANCELLED->CANCELLED) does
	// NOT emit an event and must NOT fire a wakeup — hence still 5 after it.
	if env.wake.Load() != 5 { // 3 StartRun + 1 foreign CreateRunSummary + 1 CancelRun
		t.Fatalf("wakeups = %d, want 5", env.wake.Load())
	}

	replayedAfterCancel, err := env.store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID1,
		AfterRunSeq: 0,
		Limit:       10,
	})
	if err != nil || len(replayedAfterCancel) != 2 {
		t.Fatalf("ReplayAfter cancel = (%d, %v), want 2", len(replayedAfterCancel), err)
	}
	var pbEv2 architev1.ServerEvent
	if err := proto.Unmarshal(replayedAfterCancel[1].Payload, &pbEv2); err != nil {
		t.Fatalf("unmarshal cancel ServerEvent: %v", err)
	}
	if pbEv2.GetRunSeq() != 2 ||
		pbEv2.GetRunState().GetState() != architev1.RunState_RUN_STATE_CANCELLED ||
		pbEv2.GetRunState().GetPreviousState() != architev1.RunState_RUN_STATE_QUEUED ||
		pbEv2.GetRunState().GetReason() != "operator requested stop" {
		t.Fatalf("unexpected cancel ServerEvent: %+v", &pbEv2)
	}

	// 8. CancelRun on already CANCELLED run (new idempotency_key) is idempotent without duplicate event.
	cancelAgain, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
		IdempotencyKey: "cancel-1-second-key",
		RunId:          runID1.String(),
		Reason:         "second cancel",
	})
	if err != nil {
		t.Fatalf("idempotent CancelRun on CANCELLED: %v", err)
	}
	if cancelAgain.GetState() != architev1.RunState_RUN_STATE_CANCELLED || cancelAgain.GetSettledAtRunSeq() != 2 {
		t.Fatalf("cancelAgain = %+v, want {CANCELLED, 2}", cancelAgain)
	}
	if env.wake.Load() != 5 {
		t.Fatalf("wakeup should not fire when no event emitted, got %d", env.wake.Load())
	}
	replayedNoDup, err := env.store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID1,
		AfterRunSeq: 0,
		Limit:       10,
	})
	if err != nil || len(replayedNoDup) != 2 {
		t.Fatalf("duplicate event emitted on CANCELLED->CANCELLED: len=%d err=%v", len(replayedNoDup), err)
	}

	// 9. CancelRun on COMPLETED and FAILED_TERMINAL rejects with FailedPrecondition and leaves ZERO COMPLETED idempotency row.
	legFailedID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	if _, err := env.store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       legFailedID,
		Status:      ports.RunStatusFailed,
		NextRunSeq:  4,
		CreatedAtUs: env.clock.Load(),
	}); err != nil {
		t.Fatalf("CreateRun failed: %v", err)
	}

	for _, tc := range []struct {
		name  string
		runID string
		key   string
	}{
		{name: "completed", runID: legCompletedID.String(), key: "cancel-completed"},
		{name: "failed_terminal", runID: legFailedID.String(), key: "cancel-failed"},
	} {
		_, cErr := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
			IdempotencyKey: tc.key,
			RunId:          tc.runID,
		})
		if status.Code(cErr) != codes.FailedPrecondition {
			t.Fatalf("CancelRun(%s) code = %v, want FailedPrecondition (err=%v)", tc.name, status.Code(cErr), cErr)
		}
		var rows int
		if qErr := env.db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM rpc_idempotency_keys WHERE idempotency_key = ?", tc.key).Scan(&rows); qErr != nil {
			t.Fatalf("count idempotency rows: %v", qErr)
		}
		if rows != 0 {
			t.Fatalf("CancelRun(%s) left %d idempotency rows, want 0", tc.name, rows)
		}
	}

	// Cross-tenant CancelRun -> NotFound, zero idempotency row.
	if _, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
		IdempotencyKey: "cancel-foreign",
		RunId:          foreignID.String(),
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("cross-tenant CancelRun code = %v, want NotFound", status.Code(err))
	}
	var foreignIdemp int
	if err := env.db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM rpc_idempotency_keys WHERE idempotency_key = ?", "cancel-foreign").Scan(&foreignIdemp); err != nil {
		t.Fatalf("count foreign idempotency: %v", err)
	}
	if foreignIdemp != 0 {
		t.Fatalf("cross-tenant CancelRun left %d idempotency rows, want 0", foreignIdemp)
	}
}

func TestUnaryRunAPIs_ValidationBackpressureInProgressAndRollback(t *testing.T) {
	env := startRunTestServer(t, 1, sqlite.WithDefaultMaxOutboxPending(1))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Invalid inputs fail fast with InvalidArgument without touching rpc_idempotency_keys.
	for _, badReq := range []*architev1.StartRunRequest{
		{IdempotencyKey: "  ", ScopeId: "repo/x", Objective: "go"},
		{IdempotencyKey: "k-bad-scope", ScopeId: "  ", Objective: "go"},
		{IdempotencyKey: "k-bad-obj", ScopeId: "repo/x", Objective: ""},
		{IdempotencyKey: "k-bad-tier", ScopeId: "repo/x", Objective: "go", RequestedTier: architev1.ExecutionTier(99)},
	} {
		if _, err := env.client.StartRun(ctx, badReq, grpc.WaitForReady(true)); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("StartRun(%+v) code = %v, want InvalidArgument", badReq, status.Code(err))
		}
	}
	if _, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{IdempotencyKey: "k-bad-runid", RunId: "bad"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CancelRun(bad run_id) code = %v, want InvalidArgument", status.Code(err))
	}

	var badIdempRows int
	if err := env.db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM rpc_idempotency_keys").Scan(&badIdempRows); err != nil {
		t.Fatalf("count idempotency rows: %v", err)
	}
	if badIdempRows != 0 {
		t.Fatalf("invalid inputs created %d idempotency rows, want 0", badIdempRows)
	}

	// First StartRun succeeds (fills outbox pending=1).
	r1, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "bp-1",
		ScopeId:        "repo/bp",
		Objective:      "first",
	})
	if err != nil {
		t.Fatalf("StartRun bp-1: %v", err)
	}

	// Second StartRun hits outbox backpressure -> ResourceExhausted and zero persisted idempotency row.
	_, bpErr := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "bp-2",
		ScopeId:        "repo/bp",
		Objective:      "second",
	})
	if status.Code(bpErr) != codes.ResourceExhausted {
		t.Fatalf("StartRun bp-2 code = %v, want ResourceExhausted (err=%v)", status.Code(bpErr), bpErr)
	}
	var bp2Rows int
	if err := env.db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM rpc_idempotency_keys WHERE idempotency_key = ?", "bp-2").Scan(&bp2Rows); err != nil {
		t.Fatalf("count bp-2: %v", err)
	}
	if bp2Rows != 0 {
		t.Fatalf("backpressure-rejected StartRun left %d idempotency rows, want 0", bp2Rows)
	}

	// CancelRun bypasses backpressure (Critical=true) even when outbox pending == MaxOutboxPending.
	c1, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
		IdempotencyKey: "bp-cancel-1",
		RunId:          r1.GetRunId(),
		Reason:         "critical bypass",
	})
	if err != nil || c1.GetState() != architev1.RunState_RUN_STATE_CANCELLED || c1.GetSettledAtRunSeq() != 2 {
		t.Fatalf("CancelRun under backpressure = (%+v, %v)", c1, err)
	}

	// Concurrent in-flight StartRun returns ERROR_CODE_IDEMPOTENCY_IN_PROGRESS with retry_after_ms="500".
	// Use a dedicated local server with a blocking RunControlStore wrapper.
	entered := make(chan struct{})
	release := make(chan struct{})
	var closeOnce sync.Once

	dir2 := t.TempDir()
	db2, err := sqlite.Open(t.Context(), filepath.Join(dir2, "core.db"))
	if err != nil {
		t.Fatalf("sqlite.Open db2: %v", err)
	}
	t.Cleanup(func() { _ = db2.Close() })
	if err := migrations.Migrate(t.Context(), db2); err != nil {
		t.Fatalf("Migrate db2: %v", err)
	}
	if err := migrations.SeedSystemTenants(t.Context(), db2); err != nil {
		t.Fatalf("SeedSystemTenants db2: %v", err)
	}
	baseStore2 := sqlite.NewControlPlaneStoreWithOptions(db2, sqlite.WithDefaultMaxOutboxPending(10))
	blockingStore := &blockingRunControlStore{
		RunControlStore: baseStore2,
		onCreate: func(ctx context.Context) {
			closeOnce.Do(func() { close(entered) })
			select {
			case <-release:
			case <-ctx.Done():
			}
		},
	}

	sock2 := filepath.Join(dir2, "archite2.sock")
	srvCtx2, srvCancel2 := context.WithCancel(t.Context())
	lis2, err := Open(srvCtx2, sock2)
	if err != nil {
		srvCancel2()
		t.Fatalf("Open sock2: %v", err)
	}
	t.Cleanup(func() {
		if err := lis2.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("lis2.Close: %v", err)
		}
	})
	srv2 := New(Config{
		Version:          "test-inprog",
		ShutdownTimeout:  5 * time.Second,
		IdempotencyStore: baseStore2,
		RunControlStore:  blockingStore,
		MaxOutboxPending: 10,
	}, obs.New(obs.Config{Level: slog.LevelError, Writer: io.Discard}))
	serveErr2 := make(chan error, 1)
	go func() { serveErr2 <- srv2.Serve(srvCtx2, lis2.NetListener()) }()
	t.Cleanup(func() {
		srvCancel2()
		waitServeErr(t, serveErr2)
	})

	conn2, err := grpc.NewClient("unix://"+sock2, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("NewClient sock2: %v", err)
	}
	t.Cleanup(func() { _ = conn2.Close() })
	client2 := architev1.NewArchiteuthisServiceClient(conn2)

	firstDone := make(chan error, 1)
	concReq := &architev1.StartRunRequest{
		IdempotencyKey: strings.Repeat("k", 16),
		ScopeId:        "repo/conc",
		Objective:      "race",
	}
	go func() {
		_, callErr := client2.StartRun(ctx, concReq, grpc.WaitForReady(true))
		firstDone <- callErr
	}()

	<-entered
	_, dupErr := client2.StartRun(ctx, concReq)
	info, infoErr := architeerr.FromError(dupErr)
	if infoErr != nil || info.Reason != architeerr.ReasonIdempotencyInProgress || info.Code != codes.Aborted || info.Metadata[architeerr.MetadataRetryAfterMS] != "500" {
		t.Fatalf("in-progress info = (%+v, %v), want ERROR_CODE_IDEMPOTENCY_IN_PROGRESS retry_after_ms=500", info, infoErr)
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first concurrent StartRun err: %v", err)
	}

	// Mid-TX rollback after CreateRunSummary leaves ZERO runs row and ZERO COMPLETED idempotency row.
	var failAfterCreate atomic.Bool
	failAfterCreate.Store(true)
	blockingStore.afterCreateErr = func() error {
		if failAfterCreate.Load() {
			return errors.New("forced mid-tx failure")
		}
		return nil
	}
	rbReq := &architev1.StartRunRequest{
		IdempotencyKey: "k-midtx-rollback",
		ScopeId:        "repo/rb",
		Objective:      "rollback",
	}
	if _, rbErr := client2.StartRun(ctx, rbReq); status.Code(rbErr) != codes.Internal {
		t.Fatalf("mid-tx rollback StartRun code = %v, want Internal (err=%v)", status.Code(rbErr), rbErr)
	}
	var rbRuns, rbIdemp int
	if err := db2.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM runs WHERE scope_id = ?", "repo/rb").Scan(&rbRuns); err != nil {
		t.Fatalf("count rb runs: %v", err)
	}
	if err := db2.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM rpc_idempotency_keys WHERE idempotency_key = ?", "k-midtx-rollback").Scan(&rbIdemp); err != nil {
		t.Fatalf("count rb idemp: %v", err)
	}
	if rbRuns != 0 || rbIdemp != 0 {
		t.Fatalf("mid-tx rollback left runs=%d idemp=%d, want 0, 0", rbRuns, rbIdemp)
	}

	// ListRuns clamps page_size <= 0 -> 50 and > 200 -> 200.
	if _, err := client2.ListRuns(ctx, &architev1.ListRunsRequest{PageSize: 0}); err != nil {
		t.Fatalf("ListRuns(page_size=0): %v", err)
	}
	if blockingStore.lastLimit != ports.DefaultListRunsLimit {
		t.Fatalf("ListRuns(page_size=0) limit = %d, want %d", blockingStore.lastLimit, ports.DefaultListRunsLimit)
	}
	if _, err := client2.ListRuns(ctx, &architev1.ListRunsRequest{PageSize: 999}); err != nil {
		t.Fatalf("ListRuns(page_size=999): %v", err)
	}
	if blockingStore.lastLimit != ports.MaxListRunsLimit {
		t.Fatalf("ListRuns(page_size=999) limit = %d, want %d", blockingStore.lastLimit, ports.MaxListRunsLimit)
	}
}

type blockingRunControlStore struct {
	ports.RunControlStore
	onCreate       func(ctx context.Context)
	afterCreateErr func() error
	lastLimit      int
}

func (b *blockingRunControlStore) CreateRunSummary(ctx context.Context, params ports.CreateRunSummaryParams) (ports.RunSummary, error) {
	if b.onCreate != nil {
		b.onCreate(ctx)
	}
	summary, err := b.RunControlStore.CreateRunSummary(ctx, params)
	if err != nil {
		return summary, err
	}
	if b.afterCreateErr != nil {
		if aErr := b.afterCreateErr(); aErr != nil {
			return ports.RunSummary{}, aErr
		}
	}
	return summary, nil
}

func (b *blockingRunControlStore) ListRunsSummary(ctx context.Context, filter ports.ListRunsSummaryFilter) (ports.ListRunsSummaryPage, error) {
	b.lastLimit = filter.Limit
	return b.RunControlStore.ListRunsSummary(ctx, filter)
}

type recordingDispatcher struct {
	mu      sync.Mutex
	wakeups []identity.BinaryUUID
	cancels []identity.BinaryUUID
}

func (d *recordingDispatcher) Wakeup(runID identity.BinaryUUID) {
	d.mu.Lock()
	d.wakeups = append(d.wakeups, runID)
	d.mu.Unlock()
}

func (d *recordingDispatcher) CancelActive(runID identity.BinaryUUID) {
	d.mu.Lock()
	d.cancels = append(d.cancels, runID)
	d.mu.Unlock()
}

func (d *recordingDispatcher) Wakeups() []identity.BinaryUUID {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]identity.BinaryUUID, len(d.wakeups))
	copy(out, d.wakeups)
	return out
}

func (d *recordingDispatcher) Cancels() []identity.BinaryUUID {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]identity.BinaryUUID, len(d.cancels))
	copy(out, d.cancels)
	return out
}

func startRunTestServerWithDispatcher(t *testing.T, disp ports.RunDispatcher) *runTestEnv {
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

	store := sqlite.NewControlPlaneStoreWithOptions(db, sqlite.WithDefaultMaxOutboxPending(64))
	var wake atomic.Int32
	store.SetOutboxWakeup(func() { wake.Add(1) })

	bus := eventbus.New(eventbus.Config{BufferSize: 16})
	t.Cleanup(func() { _ = bus.Close() })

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
		Version:           "test-run-dispatcher",
		ShutdownTimeout:   5 * time.Second,
		ReadyCheck:        db.PingContext,
		ControlPlaneStore: store,
		ReplayRetention:   ports.MinReplayRetention,
		MaxOutboxPending:  64,
		EventBus:          bus,
		IdempotencyStore:  store,
		RunControlStore:   store,
		RunDispatcher:     disp,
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

	return &runTestEnv{
		db:     db,
		store:  store,
		bus:    bus,
		client: architev1.NewArchiteuthisServiceClient(conn),
		clock:  &clock,
		wake:   &wake,
	}
}

func TestInvariant_StartRun_Defaults(t *testing.T) {
	disp := &recordingDispatcher{}
	env := startRunTestServerWithDispatcher(t, disp)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// 1. Omitted target -> QUEUED with empty target fields and zero Wakeup.
	r1, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "defaults-omitted",
		ScopeId:        "repo/x",
		Objective:      "no target",
	}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("StartRun omitted: %v", err)
	}
	if r1.GetState() != architev1.RunState_RUN_STATE_QUEUED {
		t.Fatalf("r1 state = %v, want QUEUED", r1.GetState())
	}
	id1, err := identity.ParseBinaryUUID(r1.GetRunId())
	if err != nil {
		t.Fatalf("parse id1: %v", err)
	}
	sum1, err := env.store.GetRunSummary(ctx, identity.SoloLocalTenantUUID, id1)
	if err != nil {
		t.Fatalf("GetRunSummary(1): %v", err)
	}
	if sum1.AdapterID != "" || sum1.RepoPath != "" || sum1.BaseRef != "" {
		t.Fatalf("omitted target summary = (%q, %q, %q), want all empty", sum1.AdapterID, sum1.RepoPath, sum1.BaseRef)
	}
	if len(disp.Wakeups()) != 0 {
		t.Fatalf("omitted target triggered Wakeup: %v", disp.Wakeups())
	}

	// 2. adapter_id + repo_path without base_ref -> defaults base_ref to "HEAD" and dispatches Wakeup once.
	adapterID := "claude-code-cli"
	repoPath := t.TempDir()
	req2 := &architev1.StartRunRequest{
		IdempotencyKey: "defaults-head",
		ScopeId:        "repo/exec",
		Objective:      "run task",
		AdapterId:      &adapterID,
		RepoPath:       &repoPath,
	}
	r2, err := env.client.StartRun(ctx, req2)
	if err != nil {
		t.Fatalf("StartRun target without base_ref: %v", err)
	}
	id2, err := identity.ParseBinaryUUID(r2.GetRunId())
	if err != nil {
		t.Fatalf("parse id2: %v", err)
	}
	sum2, err := env.store.GetRunSummary(ctx, identity.SoloLocalTenantUUID, id2)
	if err != nil {
		t.Fatalf("GetRunSummary(2): %v", err)
	}
	if sum2.AdapterID != adapterID || sum2.RepoPath != repoPath || sum2.BaseRef != "HEAD" {
		t.Fatalf("summary(2) = (%q, %q, %q), want (%q, %q, %q)", sum2.AdapterID, sum2.RepoPath, sum2.BaseRef, adapterID, repoPath, "HEAD")
	}
	if got := disp.Wakeups(); len(got) != 1 || got[0] != id2 {
		t.Fatalf("Wakeups after StartRun(2) = %v, want [%s]", got, id2)
	}

	// Idempotent replay must NOT fire duplicate Wakeup.
	if _, err := env.client.StartRun(ctx, req2); err != nil {
		t.Fatalf("StartRun(2) replay: %v", err)
	}
	if got := disp.Wakeups(); len(got) != 1 {
		t.Fatalf("Wakeups after replay = %v, want len 1", got)
	}

	// 3. Explicit base_ref preserved and CancelRun invokes CancelActive only on transition.
	customRef := "  main  "
	r3, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "defaults-explicit-ref",
		ScopeId:        "repo/exec",
		Objective:      "run task main",
		AdapterId:      &adapterID,
		RepoPath:       &repoPath,
		BaseRef:        &customRef,
	})
	if err != nil {
		t.Fatalf("StartRun explicit base_ref: %v", err)
	}
	id3, err := identity.ParseBinaryUUID(r3.GetRunId())
	if err != nil {
		t.Fatalf("parse id3: %v", err)
	}
	sum3, err := env.store.GetRunSummary(ctx, identity.SoloLocalTenantUUID, id3)
	if err != nil {
		t.Fatalf("GetRunSummary(3): %v", err)
	}
	if sum3.BaseRef != "main" {
		t.Fatalf("summary(3).BaseRef = %q, want %q", sum3.BaseRef, "main")
	}

	if _, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
		IdempotencyKey: "cancel-disp-1",
		RunId:          id3.String(),
		Reason:         "stop",
	}); err != nil {
		t.Fatalf("CancelRun(id3): %v", err)
	}
	if got := disp.Cancels(); len(got) != 1 || got[0] != id3 {
		t.Fatalf("Cancels after CancelRun = %v, want [%s]", got, id3)
	}
	// Idempotent re-cancel on CANCELLED (different key) must NOT fire CancelActive again.
	if _, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
		IdempotencyKey: "cancel-disp-2",
		RunId:          id3.String(),
		Reason:         "stop again",
	}); err != nil {
		t.Fatalf("CancelRun(id3) second key: %v", err)
	}
	if got := disp.Cancels(); len(got) != 1 {
		t.Fatalf("Cancels after idempotent re-cancel = %v, want len 1", got)
	}
}

func TestInvariant_StartRun_PartialExecutionTarget_Rejected(t *testing.T) {
	disp := &recordingDispatcher{}
	env := startRunTestServerWithDispatcher(t, disp)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	adapter := "claude-code-cli"
	absRepo := t.TempDir()
	relRepo := "relative/repo"
	emptyStr := "   "
	baseRef := "HEAD"

	cases := []struct {
		name string
		req  *architev1.StartRunRequest
	}{
		{
			name: "adapter_without_repo",
			req:  &architev1.StartRunRequest{IdempotencyKey: "p-1", ScopeId: "s", Objective: "o", AdapterId: &adapter},
		},
		{
			name: "adapter_and_base_ref_without_repo",
			req:  &architev1.StartRunRequest{IdempotencyKey: "p-2", ScopeId: "s", Objective: "o", AdapterId: &adapter, BaseRef: &baseRef},
		},
		{
			name: "repo_without_adapter",
			req:  &architev1.StartRunRequest{IdempotencyKey: "p-3", ScopeId: "s", Objective: "o", RepoPath: &absRepo},
		},
		{
			name: "repo_and_base_ref_without_adapter",
			req:  &architev1.StartRunRequest{IdempotencyKey: "p-4", ScopeId: "s", Objective: "o", RepoPath: &absRepo, BaseRef: &baseRef},
		},
		{
			name: "relative_repo_path",
			req:  &architev1.StartRunRequest{IdempotencyKey: "p-5", ScopeId: "s", Objective: "o", AdapterId: &adapter, RepoPath: &relRepo},
		},
		{
			name: "empty_adapter_id",
			req:  &architev1.StartRunRequest{IdempotencyKey: "p-6", ScopeId: "s", Objective: "o", AdapterId: &emptyStr, RepoPath: &absRepo},
		},
		{
			name: "empty_repo_path",
			req:  &architev1.StartRunRequest{IdempotencyKey: "p-7", ScopeId: "s", Objective: "o", AdapterId: &adapter, RepoPath: &emptyStr},
		},
		{
			name: "empty_base_ref",
			req:  &architev1.StartRunRequest{IdempotencyKey: "p-8", ScopeId: "s", Objective: "o", AdapterId: &adapter, RepoPath: &absRepo, BaseRef: &emptyStr},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := env.client.StartRun(ctx, tc.req, grpc.WaitForReady(true))
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("StartRun(%s) code = %v, want InvalidArgument (err=%v)", tc.name, status.Code(err), err)
			}
		})
	}

	if len(disp.Wakeups()) != 0 {
		t.Fatalf("rejected StartRun calls triggered Wakeup: %v", disp.Wakeups())
	}
	var idempRows int
	if err := env.db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM rpc_idempotency_keys").Scan(&idempRows); err != nil {
		t.Fatalf("count idempotency rows: %v", err)
	}
	if idempRows != 0 {
		t.Fatalf("rejected StartRun left %d idempotency rows, want 0", idempRows)
	}
}

func TestInvariant_StartRun_BaseRefWithoutTarget_Rejected(t *testing.T) {
	disp := &recordingDispatcher{}
	env := startRunTestServerWithDispatcher(t, disp)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	baseRef := "HEAD"
	_, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "base-only-1",
		ScopeId:        "repo/x",
		Objective:      "bad",
		BaseRef:        &baseRef,
	}, grpc.WaitForReady(true))
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("StartRun(base_ref only) code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
	if len(disp.Wakeups()) != 0 {
		t.Fatalf("rejected StartRun triggered Wakeup: %v", disp.Wakeups())
	}
	var idempRows int
	if err := env.db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM rpc_idempotency_keys").Scan(&idempRows); err != nil {
		t.Fatalf("count idempotency rows: %v", err)
	}
	if idempRows != 0 {
		t.Fatalf("rejected StartRun left %d idempotency rows, want 0", idempRows)
	}
}
