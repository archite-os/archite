package grpcserver

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	grpc_health_v1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func openIdempotencyTestStore(t *testing.T) (*sqlite.DB, *sqlite.ControlPlaneStore) {
	t.Helper()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	db, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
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

func TestCanonicalizeJSON_RFC8785(t *testing.T) {
	t.Parallel()

	// Key ordering, whitespace removal, HTML chars unescaped, control chars escaped, numbers per ES Number::toString.
	input := `{
		"z": 1,
		"a": [true, false, null, -0.0, 0.0, 1e20, 1e21, 1e-6, 5e-7, 1.23e-7, 123.456, 0.25],
		"html": "<script>&\"\\</script>",
		"ctrl": "\u0000\b\f\n\r\t\u001f\u007f",
		"\uE000": "bmp_private",
		"\uD83D\uDE00": "supplementary_emoji"
	}`

	got, err := CanonicalizeJSON([]byte(input))
	if err != nil {
		t.Fatalf("CanonicalizeJSON: %v", err)
	}

	// UTF-16 code unit order puts supplementary emoji (0xD83D 0xDE00) BEFORE U+E000 (0xE000).
	want := `{"a":[true,false,null,0,0,100000000000000000000,1e+21,0.000001,5e-7,1.23e-7,123.456,0.25],"ctrl":"\u0000\b\f\n\r\t\u001f` + "\x7f" + `","html":"<script>&\"\\</script>","z":1,"😀":"supplementary_emoji","":"bmp_private"}`
	if string(got) != want {
		t.Fatalf("CanonicalizeJSON:\n got: %s\nwant: %s", got, want)
	}

	for _, bad := range []string{`{"x":1e309}`, `{"x":-1e309}`, `{bad}`, `{"a":1}{"b":2}`} {
		if _, err := CanonicalizeJSON([]byte(bad)); err == nil {
			t.Fatalf("CanonicalizeJSON(%q) expected error, got nil", bad)
		}
	}
}

func TestCanonicalRequestSHA256(t *testing.T) {
	t.Parallel()

	req1 := &architev1.StartRunRequest{
		IdempotencyKey: "k1",
		ScopeId:        "repo/main",
		Objective:      "build & <verify>",
		RequestedTier:  architev1.ExecutionTier_EXECUTION_TIER_UNSPECIFIED,
	}
	d1, err := CanonicalRequestSHA256(req1)
	if err != nil {
		t.Fatalf("CanonicalRequestSHA256(req1): %v", err)
	}
	// EmitUnpopulated=false omits REQUESTED_TIER_UNSPECIFIED, and UseProtoNames=true uses snake_case.
	wantSum := sha256.Sum256([]byte(`{"idempotency_key":"k1","objective":"build & <verify>","scope_id":"repo/main"}`))
	if wantHex := hex.EncodeToString(wantSum[:]); d1 != wantHex {
		t.Fatalf("digest = %s, want %s", d1, wantHex)
	}

	// optional field presence: nil tier_filter differs from explicit EXECUTION_TIER_UNSPECIFIED.
	listOmitted := &architev1.ListRunsRequest{ScopeId: "repo/main"}
	tierZero := architev1.ExecutionTier_EXECUTION_TIER_UNSPECIFIED
	listSetZero := &architev1.ListRunsRequest{ScopeId: "repo/main", TierFilter: &tierZero}
	dOmit, err := CanonicalRequestSHA256(listOmitted)
	if err != nil {
		t.Fatalf("CanonicalRequestSHA256(listOmitted): %v", err)
	}
	dZero, err := CanonicalRequestSHA256(listSetZero)
	if err != nil {
		t.Fatalf("CanonicalRequestSHA256(listSetZero): %v", err)
	}
	if dOmit == dZero {
		t.Fatal("expected optional tier_filter unset vs explicit UNSPECIFIED to produce distinct digests")
	}

	if _, err := CanonicalRequestSHA256(nil); err == nil {
		t.Fatal("CanonicalRequestSHA256(nil) expected error")
	}
	var typedNil *architev1.StartRunRequest
	if _, err := CanonicalRequestSHA256(typedNil); err == nil {
		t.Fatal("CanonicalRequestSHA256(typedNil) expected error")
	}
}

func TestExecuteIdempotent_MiddlewareFlow(t *testing.T) {
	db, store := openIdempotencyTestStore(t)
	now := time.Unix(1_700_000_000, 0).UTC()
	var nowMu sync.Mutex
	getNow := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	exec := NewIdempotencyExecutor(store, getNow)

	opID, err := identity.DeriveSoloOperatorID("1000")
	if err != nil {
		t.Fatalf("DeriveSoloOperatorID: %v", err)
	}
	principal := identity.Principal{
		TenantID:   identity.SoloLocalTenantUUID,
		OperatorID: opID,
	}
	ctx := identity.WithPrincipal(context.Background(), principal)
	const method = "/archite.v1.ArchiteuthisService/StartRun"

	// 0. Step 0 validation fails BEFORE lock/DB lookup.
	for _, badKey := range []string{"", "   ", strings.Repeat("x", 257)} {
		_, err := ExecuteIdempotent(ctx, exec, method, badKey, &architev1.StartRunRequest{}, func() *architev1.StartRunResponse {
			return &architev1.StartRunResponse{}
		}, nil, func(context.Context) (*architev1.StartRunResponse, func(), error) {
			t.Fatal("mutate must not run on invalid idempotency_key")
			return nil, nil, nil
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("bad key %q code = %v, want InvalidArgument", badKey, status.Code(err))
		}
	}

	_, err = ExecuteIdempotent(ctx, exec, method, "valid-key-bad-input", &architev1.StartRunRequest{}, func() *architev1.StartRunResponse {
		return &architev1.StartRunResponse{}
	}, func() error {
		return status.Error(codes.InvalidArgument, "scope_id required")
	}, func(context.Context) (*architev1.StartRunResponse, func(), error) {
		t.Fatal("mutate must not run when validateInput fails")
		return nil, nil, nil
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("validateInput failure code = %v, want InvalidArgument", status.Code(err))
	}

	// Missing or platform principal rejected fail-closed.
	if _, err := ExecuteIdempotent(context.Background(), exec, method, "k-no-auth", &architev1.StartRunRequest{}, func() *architev1.StartRunResponse {
		return &architev1.StartRunResponse{}
	}, nil, func(context.Context) (*architev1.StartRunResponse, func(), error) {
		return nil, nil, nil
	}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing principal code = %v, want Unauthenticated", status.Code(err))
	}

	platformCtx := identity.WithPrincipal(context.Background(), identity.Principal{
		TenantID:   identity.PlatformTenantUUID,
		OperatorID: opID,
	})
	if _, err := ExecuteIdempotent(platformCtx, exec, method, "k-platform", &architev1.StartRunRequest{}, func() *architev1.StartRunResponse {
		return &architev1.StartRunResponse{}
	}, nil, func(context.Context) (*architev1.StartRunResponse, func(), error) {
		return nil, nil, nil
	}); !architeerr.HasReason(err, architeerr.ReasonPlatformTenantForbidden) {
		t.Fatalf("platform principal err = %v, want ERROR_CODE_PLATFORM_TENANT_FORBIDDEN", err)
	}

	// 1. Fresh execution + atomic domain write + postCommit + lock cleanup.
	reqA := &architev1.StartRunRequest{
		IdempotencyKey: "k-start-1",
		ScopeId:        "repo/app",
		Objective:      "ship run control",
		RequestedTier:  architev1.ExecutionTier_EXECUTION_TIER_STANDARD,
	}
	runID1, err := identity.NewUUIDv7At(now)
	if err != nil {
		t.Fatalf("NewUUIDv7At: %v", err)
	}
	var mutateCount atomic.Int32
	var postCommitCount atomic.Int32

	resp1, err := ExecuteIdempotent(ctx, exec, method, reqA.GetIdempotencyKey(), reqA, func() *architev1.StartRunResponse {
		return &architev1.StartRunResponse{}
	}, nil, func(txCtx context.Context) (*architev1.StartRunResponse, func(), error) {
		mutateCount.Add(1)
		if err := store.InWriteTx(txCtx, func(ctx context.Context, tx *sql.Tx) error {
			_, execErr := tx.ExecContext(
				ctx,
				"INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 2, ?, ?)",
				identity.SoloLocalTenantUUID,
				runID1,
				now.UnixMicro(),
				now.UnixMicro(),
			)
			return execErr
		}); err != nil {
			return nil, nil, err
		}
		return &architev1.StartRunResponse{
			RunId:           runID1.String(),
			State:           architev1.RunState_RUN_STATE_QUEUED,
			EffectiveTier:   architev1.ExecutionTier_EXECUTION_TIER_STANDARD,
			CreatedAtRunSeq: 1,
		}, func() { postCommitCount.Add(1) }, nil
	})
	if err != nil {
		t.Fatalf("ExecuteIdempotent fresh: %v", err)
	}
	if resp1.GetRunId() != runID1.String() || mutateCount.Load() != 1 || postCommitCount.Load() != 1 {
		t.Fatalf("fresh resp=%+v mutate=%d postCommit=%d", resp1, mutateCount.Load(), postCommitCount.Load())
	}
	if exec.locks.activeCount() != 0 {
		t.Fatalf("active lock count = %d, want 0", exec.locks.activeCount())
	}

	// 2. Same-key replay returns cached bytes without re-running mutate or postCommit.
	resp2, err := ExecuteIdempotent(ctx, exec, method, reqA.GetIdempotencyKey(), reqA, func() *architev1.StartRunResponse {
		return &architev1.StartRunResponse{}
	}, nil, func(context.Context) (*architev1.StartRunResponse, func(), error) {
		mutateCount.Add(1)
		return nil, nil, errors.New("should not run")
	})
	if err != nil {
		t.Fatalf("ExecuteIdempotent replay: %v", err)
	}
	if !proto.Equal(resp1, resp2) || mutateCount.Load() != 1 || postCommitCount.Load() != 1 {
		t.Fatalf("replay mismatch: resp2=%+v mutate=%d postCommit=%d", resp2, mutateCount.Load(), postCommitCount.Load())
	}

	// 3. Same-key differing payload returns ERROR_CODE_IDEMPOTENCY_CONFLICT.
	reqDiff := &architev1.StartRunRequest{
		IdempotencyKey: "k-start-1",
		ScopeId:        "repo/app",
		Objective:      "different objective",
		RequestedTier:  architev1.ExecutionTier_EXECUTION_TIER_STANDARD,
	}
	_, err = ExecuteIdempotent(ctx, exec, method, reqDiff.GetIdempotencyKey(), reqDiff, func() *architev1.StartRunResponse {
		return &architev1.StartRunResponse{}
	}, nil, func(context.Context) (*architev1.StartRunResponse, func(), error) {
		mutateCount.Add(1)
		return nil, nil, nil
	})
	if !architeerr.HasReason(err, architeerr.ReasonIdempotencyConflict) {
		t.Fatalf("conflict err = %v, want ERROR_CODE_IDEMPOTENCY_CONFLICT", err)
	}
	if info, iErr := architeerr.FromError(err); iErr != nil || info.Code != codes.FailedPrecondition {
		t.Fatalf("conflict info = (%+v, %v), want FailedPrecondition", info, iErr)
	}

	// 4. Mid-TX rollback leaves no COMPLETED row and releases single-flight lock for retry.
	reqRollback := &architev1.StartRunRequest{
		IdempotencyKey: "k-rollback",
		ScopeId:        "repo/app",
		Objective:      "fail tx",
	}
	runIDFail, err := identity.NewUUIDv7At(now.Add(time.Millisecond))
	if err != nil {
		t.Fatalf("NewUUIDv7At: %v", err)
	}
	_, err = ExecuteIdempotent(ctx, exec, method, reqRollback.GetIdempotencyKey(), reqRollback, func() *architev1.StartRunResponse {
		return &architev1.StartRunResponse{}
	}, nil, func(txCtx context.Context) (*architev1.StartRunResponse, func(), error) {
		if err := store.InWriteTx(txCtx, func(ctx context.Context, tx *sql.Tx) error {
			_, execErr := tx.ExecContext(
				ctx,
				"INSERT INTO runs (tenant_id, run_id, status, next_run_seq, created_at_us, updated_at_us) VALUES (?, ?, 'pending', 2, ?, ?)",
				identity.SoloLocalTenantUUID,
				runIDFail,
				now.UnixMicro(),
				now.UnixMicro(),
			)
			return execErr
		}); err != nil {
			return nil, nil, err
		}
		return &architev1.StartRunResponse{RunId: runIDFail.String()}, func() { postCommitCount.Add(1) }, ports.ErrOutboxBackpressure
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("rollback backpressure code = %v, want ResourceExhausted (err=%v)", status.Code(err), err)
	}
	if exec.locks.activeCount() != 0 {
		t.Fatalf("active lock count after rollback = %d, want 0", exec.locks.activeCount())
	}
	var rbRows int
	if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM rpc_idempotency_keys WHERE idempotency_key = ?", "k-rollback").Scan(&rbRows); err != nil {
		t.Fatalf("count rollback idempotency row: %v", err)
	}
	if rbRows != 0 {
		t.Fatalf("rollback left %d idempotency rows, want 0", rbRows)
	}

	// 5. Concurrent duplicate in-flight returns ERROR_CODE_IDEMPOTENCY_IN_PROGRESS with retry_after_ms="500".
	reqConc := &architev1.StartRunRequest{
		IdempotencyKey: "k-concurrent",
		ScopeId:        "repo/app",
		Objective:      "concurrent",
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan error, 1)
	var concurrentPostCommitCount atomic.Int32
	go func() {
		_, callErr := ExecuteIdempotent(ctx, exec, method, reqConc.GetIdempotencyKey(), reqConc, func() *architev1.StartRunResponse {
			return &architev1.StartRunResponse{}
		}, nil, func(context.Context) (*architev1.StartRunResponse, func(), error) {
			close(entered)
			<-release
			return &architev1.StartRunResponse{RunId: runID1.String(), State: architev1.RunState_RUN_STATE_QUEUED}, func() {
				concurrentPostCommitCount.Add(1)
			}, nil
		})
		firstDone <- callErr
	}()

	<-entered
	_, dupErr := ExecuteIdempotent(ctx, exec, method, reqConc.GetIdempotencyKey(), reqConc, func() *architev1.StartRunResponse {
		return &architev1.StartRunResponse{}
	}, nil, func(context.Context) (*architev1.StartRunResponse, func(), error) {
		t.Fatal("duplicate concurrent mutate must not execute")
		return nil, nil, nil
	})
	info, infoErr := architeerr.FromError(dupErr)
	if infoErr != nil || info.Reason != architeerr.ReasonIdempotencyInProgress || info.Code != codes.Aborted || info.Metadata[architeerr.MetadataRetryAfterMS] != "500" {
		t.Fatalf("concurrent duplicate info = (%+v, %v), want IN_PROGRESS retry_after_ms=500", info, infoErr)
	}

	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first concurrent call err: %v", err)
	}
	if concurrentPostCommitCount.Load() != 1 {
		t.Fatalf("concurrent postCommit count = %d, want 1 (winner only)", concurrentPostCommitCount.Load())
	}
	if exec.locks.activeCount() != 0 {
		t.Fatalf("active lock count after concurrent call = %d, want 0", exec.locks.activeCount())
	}

	// 6. Expiry past 24h allows fresh execution with same key.
	nowMu.Lock()
	now = now.Add(24*time.Hour + time.Second)
	nowMu.Unlock()
	respExpired, err := ExecuteIdempotent(ctx, exec, method, reqA.GetIdempotencyKey(), reqDiff, func() *architev1.StartRunResponse {
		return &architev1.StartRunResponse{}
	}, nil, func(context.Context) (*architev1.StartRunResponse, func(), error) {
		mutateCount.Add(1)
		return &architev1.StartRunResponse{RunId: runIDFail.String(), State: architev1.RunState_RUN_STATE_QUEUED}, nil, nil
	})
	if err != nil || respExpired.GetRunId() != runIDFail.String() || mutateCount.Load() != 2 {
		t.Fatalf("post-expiry call = (%+v, %v) mutate=%d", respExpired, err, mutateCount.Load())
	}

	// 7. Replay after expiry-re-execution must hit the NEW cached row without re-running mutate.
	respExpiredReplay, err := ExecuteIdempotent(ctx, exec, method, reqA.GetIdempotencyKey(), reqDiff, func() *architev1.StartRunResponse {
		return &architev1.StartRunResponse{}
	}, nil, func(context.Context) (*architev1.StartRunResponse, func(), error) {
		t.Fatal("mutate must not run on post-expiry replay")
		return nil, nil, nil
	})
	if err != nil {
		t.Fatalf("post-expiry replay: %v", err)
	}
	if !proto.Equal(respExpired, respExpiredReplay) {
		t.Fatalf("post-expiry replay = %+v, want %+v", respExpiredReplay, respExpired)
	}
	if mutateCount.Load() != 2 {
		t.Fatalf("mutateCount = %d after post-expiry replay, want 2 (no extra mutation)", mutateCount.Load())
	}
}

type testIdentityService struct {
	architev1.UnimplementedArchiteuthisServiceServer
}

func (s *testIdentityService) StartRun(ctx context.Context, _ *architev1.StartRunRequest) (*architev1.StartRunResponse, error) {
	p, ok := identity.PrincipalFromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing principal")
	}
	return &architev1.StartRunResponse{
		RunId: p.TenantID.String() + "/" + p.OperatorID.String(),
		State: architev1.RunState_RUN_STATE_QUEUED,
	}, nil
}

func (s *testIdentityService) GetServerCapabilities(context.Context, *architev1.GetServerCapabilitiesRequest) (*architev1.GetServerCapabilitiesResponse, error) {
	return &architev1.GetServerCapabilitiesResponse{
		Capabilities: &architev1.ClientCapabilities{ServerVersion: "test"},
	}, nil
}

func (s *testIdentityService) SessionStream(stream grpc.BidiStreamingServer[architev1.ClientEvent, architev1.ServerEvent]) error {
	p, ok := identity.PrincipalFromContext(stream.Context())
	if !ok {
		return status.Error(codes.Unauthenticated, "missing stream principal")
	}
	if _, err := stream.Recv(); err != nil {
		return err
	}
	return stream.Send(&architev1.ServerEvent{
		RunId:   p.TenantID.String(),
		EventId: p.OperatorID.String(),
	})
}

func TestSoloPeerCredsAndInterceptorsOverUnixSocket(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "solo-peer.sock")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	lis, err := Open(ctx, sockPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := lis.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("lis.Close: %v", err)
		}
	})

	grpcSrv := grpc.NewServer(
		grpc.Creds(NewSoloPeerCredentials()),
		grpc.UnaryInterceptor(SoloIdentityUnaryInterceptor()),
		grpc.StreamInterceptor(SoloIdentityStreamInterceptor()),
	)
	architev1.RegisterArchiteuthisServiceServer(grpcSrv, &testIdentityService{})
	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(grpcSrv, healthSrv)

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- grpcSrv.Serve(lis.NetListener())
	}()
	t.Cleanup(func() {
		grpcSrv.Stop()
		if err := <-serveErr; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("grpcSrv.Serve: %v", err)
		}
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

	callCtx, callCancel := context.WithTimeout(ctx, 5*time.Second)
	defer callCancel()

	// Health and GetServerCapabilities remain accessible without blocking.
	hResp, err := grpc_health_v1.NewHealthClient(conn).Check(callCtx, &grpc_health_v1.HealthCheckRequest{}, grpc.WaitForReady(true))
	if err != nil || hResp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("health Check = (%+v, %v), want SERVING", hResp, err)
	}
	client := architev1.NewArchiteuthisServiceClient(conn)
	if capResp, err := client.GetServerCapabilities(callCtx, &architev1.GetServerCapabilitiesRequest{}); err != nil || capResp.GetCapabilities().GetServerVersion() != "test" {
		t.Fatalf("GetServerCapabilities = (%+v, %v)", capResp, err)
	}

	// Default Unix peer identity via SO_PEERCRED -> SoloLocalTenantUUID + DeriveSoloOperatorID(uid).
	wantUID := strconv.Itoa(os.Getuid())
	if os.Getuid() < 0 {
		var uErr error
		wantUID, uErr = currentUIDOrSID()
		if uErr != nil {
			t.Fatalf("currentUIDOrSID: %v", uErr)
		}
	}
	wantOp, err := identity.DeriveSoloOperatorID(wantUID)
	if err != nil {
		t.Fatalf("DeriveSoloOperatorID(%q): %v", wantUID, err)
	}
	wantCombined := identity.SoloLocalTenantUUID.String() + "/" + wantOp.String()

	resp, err := client.StartRun(callCtx, &architev1.StartRunRequest{})
	if err != nil {
		t.Fatalf("default StartRun: %v", err)
	}
	if resp.GetRunId() != wantCombined {
		t.Fatalf("default principal = %q, want %q", resp.GetRunId(), wantCombined)
	}

	// Stream interceptor also injects SO_PEERCRED principal.
	stream, err := client.SessionStream(callCtx)
	if err != nil {
		t.Fatalf("SessionStream: %v", err)
	}
	if err := stream.Send(&architev1.ClientEvent{}); err != nil {
		t.Fatalf("stream.Send: %v", err)
	}
	ev, err := stream.Recv()
	if err != nil {
		t.Fatalf("stream.Recv: %v", err)
	}
	if ev.GetRunId() != identity.SoloLocalTenantUUID.String() || ev.GetEventId() != wantOp.String() {
		t.Fatalf("stream principal = (%q, %q), want (%q, %q)", ev.GetRunId(), ev.GetEventId(), identity.SoloLocalTenantUUID.String(), wantOp.String())
	}
	_ = stream.CloseSend()

	// Explicit SoloLocalTenantUUID + valid non-nil operator UUID override succeeds.
	overrideOp := "550e8400-e29b-41d4-a716-446655440000"
	mdCtx := metadata.NewOutgoingContext(callCtx, metadata.Pairs(
		MetadataTenantID, identity.SoloLocalTenantUUID.String(),
		MetadataOperatorID, overrideOp,
	))
	respOverride, err := client.StartRun(mdCtx, &architev1.StartRunRequest{})
	if err != nil {
		t.Fatalf("override StartRun: %v", err)
	}
	if respOverride.GetRunId() != identity.SoloLocalTenantUUID.String()+"/"+overrideOp {
		t.Fatalf("override principal = %q", respOverride.GetRunId())
	}

	// Platform tenant rejected with ERROR_CODE_PLATFORM_TENANT_FORBIDDEN (unary + stream).
	for _, plat := range []string{identity.PlatformTenantUUID.String(), "platform", "PLATFORM"} {
		pCtx := metadata.NewOutgoingContext(callCtx, metadata.Pairs(MetadataTenantID, plat))
		_, pErr := client.StartRun(pCtx, &architev1.StartRunRequest{})
		if !architeerr.HasReason(pErr, architeerr.ReasonPlatformTenantForbidden) {
			t.Fatalf("platform tenant %q unary err = %v, want ERROR_CODE_PLATFORM_TENANT_FORBIDDEN", plat, pErr)
		}
		pStream, sErr := client.SessionStream(pCtx)
		if sErr == nil {
			_, sErr = pStream.Recv()
		}
		if !architeerr.HasReason(sErr, architeerr.ReasonPlatformTenantForbidden) {
			t.Fatalf("platform tenant %q stream err = %v, want ERROR_CODE_PLATFORM_TENANT_FORBIDDEN", plat, sErr)
		}
	}

	// Invalid tenant claims rejected.
	for _, badTenant := range []struct {
		val  string
		code codes.Code
	}{
		{val: "00000000-0000-0000-0000-000000000000", code: codes.InvalidArgument},
		{val: "local", code: codes.InvalidArgument},
		{val: "solo-local", code: codes.InvalidArgument},
		{val: "not-a-uuid", code: codes.InvalidArgument},
		{val: "550e8400-e29b-41d4-a716-446655440000", code: codes.PermissionDenied},
	} {
		bCtx := metadata.NewOutgoingContext(callCtx, metadata.Pairs(MetadataTenantID, badTenant.val))
		_, bErr := client.StartRun(bCtx, &architev1.StartRunRequest{})
		if status.Code(bErr) != badTenant.code {
			t.Fatalf("bad tenant %q code = %v, want %v (err=%v)", badTenant.val, status.Code(bErr), badTenant.code, bErr)
		}
	}

	// Invalid operator overrides rejected with InvalidArgument.
	for _, badOp := range []string{
		"",
		"00000000-0000-0000-0000-000000000000",
		"local",
		"solo-local",
		"platform",
		"not-a-uuid",
		strings.ToUpper(overrideOp),
	} {
		bCtx := metadata.NewOutgoingContext(callCtx, metadata.Pairs(MetadataOperatorID, badOp))
		_, bErr := client.StartRun(bCtx, &architev1.StartRunRequest{})
		if status.Code(bErr) != codes.InvalidArgument {
			t.Fatalf("bad operator %q code = %v, want InvalidArgument (err=%v)", badOp, status.Code(bErr), bErr)
		}
	}

	// Duplicate metadata keys rejected.
	dupCtx := metadata.NewOutgoingContext(callCtx, metadata.Pairs(
		MetadataOperatorID, overrideOp,
		MetadataOperatorID, overrideOp,
	))
	if _, dupErr := client.StartRun(dupCtx, &architev1.StartRunRequest{}); status.Code(dupErr) != codes.InvalidArgument {
		t.Fatalf("duplicate operator metadata code = %v, want InvalidArgument", status.Code(dupErr))
	}
}

func TestExecuteIdempotent_ConcurrentStressUnderRace(t *testing.T) {
	_, store := openIdempotencyTestStore(t)
	exec := NewIdempotencyExecutor(store, time.Now)

	opID, err := identity.DeriveSoloOperatorID("1000")
	if err != nil {
		t.Fatalf("DeriveSoloOperatorID: %v", err)
	}
	ctx := identity.WithPrincipal(context.Background(), identity.Principal{
		TenantID:   identity.SoloLocalTenantUUID,
		OperatorID: opID,
	})
	const method = "/archite.v1.ArchiteuthisService/StartRun"

	const workers = 16
	var wg sync.WaitGroup
	var successCount atomic.Int32
	var inProgressCount atomic.Int32
	var mutateRuns atomic.Int32
	errCh := make(chan error, workers)

	req := &architev1.StartRunRequest{
		IdempotencyKey: "k-stress-same",
		ScopeId:        "repo/stress",
		Objective:      "race test",
	}

	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			resp, callErr := ExecuteIdempotent(ctx, exec, method, req.GetIdempotencyKey(), req, func() *architev1.StartRunResponse {
				return &architev1.StartRunResponse{}
			}, nil, func(context.Context) (*architev1.StartRunResponse, func(), error) {
				mutateRuns.Add(1)
				time.Sleep(15 * time.Millisecond)
				return &architev1.StartRunResponse{
					RunId: "018f4b2a-8c3d-7e91-8abc-1234567890ef",
					State: architev1.RunState_RUN_STATE_QUEUED,
				}, nil, nil
			})
			if callErr == nil {
				if resp.GetRunId() != "018f4b2a-8c3d-7e91-8abc-1234567890ef" {
					errCh <- fmt.Errorf("unexpected RunId %q", resp.GetRunId())
					return
				}
				successCount.Add(1)
				return
			}
			if architeerr.HasReason(callErr, architeerr.ReasonIdempotencyInProgress) {
				inProgressCount.Add(1)
				return
			}
			errCh <- callErr
		}()
	}
	wg.Wait()
	close(errCh)

	for e := range errCh {
		t.Fatalf("unexpected concurrent error: %v", e)
	}
	if mutateRuns.Load() != 1 {
		t.Fatalf("mutateRuns = %d, want exactly 1", mutateRuns.Load())
	}
	if successCount.Load() < 1 || successCount.Load()+inProgressCount.Load() != workers {
		t.Fatalf("success=%d inProgress=%d, total=%d", successCount.Load(), inProgressCount.Load(), workers)
	}
	if exec.locks.activeCount() != 0 {
		t.Fatalf("active lock count = %d, want 0", exec.locks.activeCount())
	}

	// Post-stress replay must hit cache (mutateRuns unchanged at 1).
	respAfter, err := ExecuteIdempotent(ctx, exec, method, req.GetIdempotencyKey(), req, func() *architev1.StartRunResponse {
		return &architev1.StartRunResponse{}
	}, nil, func(context.Context) (*architev1.StartRunResponse, func(), error) {
		t.Fatal("mutate must not run on post-stress replay")
		return nil, nil, nil
	})
	if err != nil {
		t.Fatalf("post-stress replay: %v", err)
	}
	if respAfter.GetRunId() != "018f4b2a-8c3d-7e91-8abc-1234567890ef" {
		t.Fatalf("post-stress replay RunId = %q, want cached value", respAfter.GetRunId())
	}
	if mutateRuns.Load() != 1 {
		t.Fatalf("mutateRuns = %d after post-stress replay, want 1", mutateRuns.Load())
	}
}
