package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	grpcserver "github.com/archite-os/archite/server/internal/adapters/grpc"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/config"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	grpc_health_v1 "google.golang.org/grpc/health/grpc_health_v1"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func waitForSocket(t *testing.T, sockPath string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for {
		if fi, err := os.Lstat(sockPath); err == nil && fi.Mode()&os.ModeSocket != 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for socket %s", sockPath)
		}
		select {
		case <-t.Context().Done():
			t.Fatalf("test context cancelled while waiting for socket %s: %v", sockPath, t.Context().Err())
		case <-ticker.C:
		}
	}
}

func waitRunErr(t *testing.T, runErr <-chan error) {
	t.Helper()
	select {
	case err := <-runErr:
		if err != nil {
			t.Errorf("app.Run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Errorf("timed out waiting for app.Run to return")
	}
}

func TestRunLifecycleLockAndCleanup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "archite")
	sockPath := filepath.Join(dir, "dev.sock")
	cfg := config.Config{
		Version:         "v0.0.1-test",
		SocketPath:      sockPath,
		CoreDBPath:      filepath.Join(t.TempDir(), "core.db"),
		ShutdownTimeout: 5 * time.Second,
	}
	logger := obs.New(obs.Config{
		Level:  slog.LevelError,
		Writer: io.Discard,
	})

	ctx, cancel := context.WithCancel(t.Context())
	runErr := make(chan error, 1)
	go func() {
		runErr <- Run(ctx, cfg, logger)
	}()

	runDone := false
	t.Cleanup(func() {
		cancel()
		if !runDone {
			waitRunErr(t, runErr)
		}
	})

	waitForSocket(t, sockPath, 2*time.Second)

	// Permisos de directorio (0700) y socket (0600).
	dirFI, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if perm := dirFI.Mode().Perm(); perm != 0o700 {
		t.Fatalf("dir perm = %o, want 0700", perm)
	}
	sockFI, err := os.Lstat(sockPath)
	if err != nil {
		t.Fatalf("lstat sock: %v", err)
	}
	if perm := sockFI.Mode().Perm(); perm != 0o600 {
		t.Fatalf("sock perm = %o, want 0600", perm)
	}

	// Segunda instancia sobre el mismo socket debe fallar por flock (no por timeout).
	ctx2, cancel2 := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel2()
	if err := Run(ctx2, cfg, logger); err == nil {
		t.Fatalf("expected second app.Run on same socket to fail")
	} else if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second app.Run hung until deadline instead of failing on flock: %v", err)
	}

	conn, err := grpc.NewClient(
		"unix://"+sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc new client: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("conn close: %v", err)
		}
	})

	callCtx, callCancel := context.WithTimeout(ctx, 5*time.Second)
	defer callCancel()

	healthClient := grpc_health_v1.NewHealthClient(conn)
	healthResp, err := healthClient.Check(
		callCtx,
		&grpc_health_v1.HealthCheckRequest{Service: ""},
		grpc.WaitForReady(true),
	)
	if err != nil {
		t.Fatalf("health check: %v", err)
	}
	if healthResp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("got status %v, want SERVING", healthResp.GetStatus())
	}

	client := architev1.NewArchiteuthisServiceClient(conn)
	capResp, err := client.GetServerCapabilities(callCtx, &architev1.GetServerCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("get server capabilities: %v", err)
	}
	caps := capResp.GetCapabilities()
	if caps == nil || caps.GetServerVersion() != cfg.Version || !slices.Equal(caps.GetSupportedLanguages(), []string{"en"}) {
		t.Fatalf("unexpected capabilities: %+v", caps)
	}

	// Shutdown graceful, limpieza del .sock, liberación del flock y rechazo posterior.
	cancel()
	runDone = true
	waitRunErr(t, runErr)

	if _, err := os.Lstat(sockPath); !os.IsNotExist(err) {
		t.Fatalf("expected socket %s to be removed on shutdown, err = %v", sockPath, err)
	}

	postCtx, postCancel := context.WithTimeout(t.Context(), time.Second)
	defer postCancel()
	if postResp, err := healthClient.Check(postCtx, &grpc_health_v1.HealthCheckRequest{Service: ""}); err == nil {
		t.Fatalf("expected transport error after shutdown, got status %v", postResp.GetStatus())
	}

	// Verifica que el flock quedó libre permitiendo reabrir el mismo socket.
	reopened, err := grpcserver.Open(t.Context(), sockPath)
	if err != nil {
		t.Fatalf("expected flock to be released after shutdown, Open failed: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close reopened listener: %v", err)
	}
}

func TestRunAlreadyCanceledContextReturnsNilWithoutTouchingDisk(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "never-created")
	cfg := config.Config{
		Version:         "dev",
		SocketPath:      filepath.Join(dir, "dev.sock"),
		CoreDBPath:      filepath.Join(dir, "core.db"),
		ShutdownTimeout: 5 * time.Second,
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	if err := Run(ctx, cfg, nil); err != nil {
		t.Fatalf("expected nil error for pre-cancelled context, got %v", err)
	}
	if _, err := os.Lstat(dir); !os.IsNotExist(err) {
		t.Fatalf("expected socket dir not to be created, lstat err = %v", err)
	}
}

func TestRunOpenFailureReturnsError(t *testing.T) {
	notADir := filepath.Join(t.TempDir(), "regular-file")
	if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}

	cfg := config.Config{
		Version:         "dev",
		SocketPath:      filepath.Join(notADir, "dev.sock"),
		CoreDBPath:      filepath.Join(t.TempDir(), "core.db"),
		ShutdownTimeout: 5 * time.Second,
	}

	if err := Run(t.Context(), cfg, nil); err == nil {
		t.Fatalf("expected Run to fail when socket dir is a regular file")
	}
}

func TestRunWithNilLoggerAndZeroTimeoutDoesNotPanic(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "nil-logger.sock")
	cfg := config.Config{
		Version:         "dev",
		SocketPath:      sockPath,
		CoreDBPath:      filepath.Join(t.TempDir(), "core.db"),
		ShutdownTimeout: 0,
	}

	ctx, cancel := context.WithCancel(t.Context())
	runErr := make(chan error, 1)
	go func() {
		runErr <- Run(ctx, cfg, nil)
	}()

	runDone := false
	t.Cleanup(func() {
		cancel()
		if !runDone {
			waitRunErr(t, runErr)
		}
	})

	waitForSocket(t, sockPath, 2*time.Second)
	cancel()
	runDone = true
	waitRunErr(t, runErr)
}

func TestRunMissingCoreDBPathReturnsError(t *testing.T) {
	sockDir := filepath.Join(t.TempDir(), "run")
	cfg := config.Config{
		Version:    "dev",
		SocketPath: filepath.Join(sockDir, "dev.sock"),
	}
	if err := Run(t.Context(), cfg, nil); err == nil {
		t.Fatalf("expected error when both CoreDBPath and DataDir are empty")
	}
	if _, err := os.Stat(sockDir); !os.IsNotExist(err) {
		t.Fatalf("socket dir %s was created despite missing CoreDBPath: err=%v", sockDir, err)
	}
}

func TestRunWithInvalidCoreDBPathReturnsError(t *testing.T) {
	base := t.TempDir()
	notADir := filepath.Join(base, "notadir")
	if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
		t.Fatalf("write regular file: %v", err)
	}
	cfg := config.Config{
		Version:    "dev",
		SocketPath: filepath.Join(base, "dev.sock"),
		CoreDBPath: filepath.Join(notADir, "core.db"),
	}
	if err := Run(t.Context(), cfg, nil); err == nil {
		t.Fatalf("expected error when CoreDBPath parent is a regular file")
	}
}

func TestRunFullLifecyclePersistenceAndReadiness(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	sockPath := filepath.Join(root, "run", "archite.sock")
	coreDBPath := filepath.Join(dataDir, "core.db")

	cfg := config.Config{
		Version:         "v1.5.0-test",
		SocketPath:      sockPath,
		DataDir:         dataDir,
		ShutdownTimeout: 5 * time.Second,
	}
	logger := obs.New(obs.Config{
		Level:  slog.LevelError,
		Writer: io.Discard,
	})

	runID, err := identity.ParseBinaryUUID("01950f08-9b7a-7d31-8b11-111111111111")
	if err != nil {
		t.Fatalf("parse runID: %v", err)
	}
	nodeID, err := identity.ParseBinaryUUID("01950f08-9b7a-7d31-8b22-222222222222")
	if err != nil {
		t.Fatalf("parse nodeID: %v", err)
	}

	// Boot 1: opens core.db from DataDir, migrates, seeds system tenants, serves gRPC + health SERVING.
	ctx1, cancel1 := context.WithCancel(t.Context())
	runErr1 := make(chan error, 1)
	go func() {
		runErr1 <- Run(ctx1, cfg, logger)
	}()
	done1 := false
	t.Cleanup(func() {
		cancel1()
		if !done1 {
			waitRunErr(t, runErr1)
		}
	})

	waitForSocket(t, sockPath, 2*time.Second)

	conn1, err := grpc.NewClient("unix://"+sockPath, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc new client boot 1: %v", err)
	}
	conn1Closed := false
	t.Cleanup(func() {
		if !conn1Closed {
			if err := conn1.Close(); err != nil {
				t.Errorf("close conn1: %v", err)
			}
		}
	})

	callCtx1, callCancel1 := context.WithTimeout(ctx1, 5*time.Second)
	defer callCancel1()

	healthResp1, err := grpc_health_v1.NewHealthClient(conn1).Check(
		callCtx1,
		&grpc_health_v1.HealthCheckRequest{Service: ""},
		grpc.WaitForReady(true),
	)
	if err != nil {
		t.Fatalf("health check boot 1: %v", err)
	}
	if healthResp1.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("boot 1 health status = %v, want SERVING", healthResp1.GetStatus())
	}

	// Verify core.db was created, migrated, and seeded with both system tenants, and persist a run + node.
	db1, err := sqlite.Open(t.Context(), coreDBPath)
	if err != nil {
		t.Fatalf("open core.db during boot 1: %v", err)
	}
	t.Cleanup(func() {
		if err := db1.Close(); err != nil {
			t.Errorf("close db1: %v", err)
		}
	})

	for _, tc := range []struct {
		id       identity.TenantID
		slug     string
		isSystem int
	}{
		{id: identity.PlatformTenantUUID, slug: "platform", isSystem: 1},
		{id: identity.SoloLocalTenantUUID, slug: "solo-local", isSystem: 0},
	} {
		var slug string
		var isSystem int
		if err := db1.Reader().QueryRowContext(
			t.Context(),
			"SELECT slug, is_system FROM tenants WHERE tenant_id = ?",
			tc.id,
		).Scan(&slug, &isSystem); err != nil {
			t.Fatalf("query seeded tenant %s: %v", tc.id, err)
		}
		if slug != tc.slug || isSystem != tc.isSystem {
			t.Fatalf("seeded tenant %s = (%q, %d), want (%q, %d)", tc.id, slug, isSystem, tc.slug, tc.isSystem)
		}
	}

	store1 := sqlite.NewControlPlaneStore(db1)
	if _, err := store1.CreateRun(t.Context(), ports.CreateRunParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		Status:      ports.RunStatusRunning,
		NextRunSeq:  3,
		CreatedAtUs: 1000,
		UpdatedAtUs: 1100,
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if _, err := store1.UpsertNode(t.Context(), ports.UpsertNodeParams{
		TenantID:          identity.SoloLocalTenantUUID,
		RunID:             runID,
		NodeID:            nodeID,
		State:             ports.NodeStateCompleted,
		LastAppliedRunSeq: 2,
		InfraRetries:      1,
		CreatedAtUs:       1050,
		UpdatedAtUs:       1100,
	}); err != nil {
		t.Fatalf("upsert node: %v", err)
	}

	if err := db1.Close(); err != nil {
		t.Fatalf("close db1: %v", err)
	}
	conn1Closed = true
	if err := conn1.Close(); err != nil {
		t.Fatalf("close conn1: %v", err)
	}

	// Cleanly shut down Boot 1.
	cancel1()
	done1 = true
	waitRunErr(t, runErr1)

	// Boot 1 must have removed its socket on shutdown; otherwise Boot 2's
	// waitForSocket would succeed even without stale-socket recovery, hiding
	// cleanup bugs.
	if _, err := os.Lstat(sockPath); !os.IsNotExist(err) {
		t.Fatalf("socket %s not removed after boot 1 shutdown: err=%v", sockPath, err)
	}

	// Boot 2: restart app.Run on the same core.db and verify idempotent migrate/seed and persisted state.
	ctx2, cancel2 := context.WithCancel(t.Context())
	runErr2 := make(chan error, 1)
	go func() {
		runErr2 <- Run(ctx2, cfg, logger)
	}()
	done2 := false
	t.Cleanup(func() {
		cancel2()
		if !done2 {
			waitRunErr(t, runErr2)
		}
	})

	waitForSocket(t, sockPath, 2*time.Second)

	conn2, err := grpc.NewClient("unix://"+sockPath, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc new client boot 2: %v", err)
	}
	t.Cleanup(func() {
		if err := conn2.Close(); err != nil {
			t.Errorf("close conn2: %v", err)
		}
	})

	callCtx2, callCancel2 := context.WithTimeout(ctx2, 5*time.Second)
	defer callCancel2()

	healthResp2, err := grpc_health_v1.NewHealthClient(conn2).Check(
		callCtx2,
		&grpc_health_v1.HealthCheckRequest{Service: ""},
		grpc.WaitForReady(true),
	)
	if err != nil {
		t.Fatalf("health check boot 2: %v", err)
	}
	if healthResp2.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("boot 2 health status = %v, want SERVING", healthResp2.GetStatus())
	}

	db2, err := sqlite.Open(t.Context(), coreDBPath)
	if err != nil {
		t.Fatalf("open core.db during boot 2: %v", err)
	}
	t.Cleanup(func() {
		if err := db2.Close(); err != nil {
			t.Errorf("close db2: %v", err)
		}
	})

	store2 := sqlite.NewControlPlaneStore(db2)
	gotRun, err := store2.GetRun(t.Context(), identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("get persisted run after restart: %v", err)
	}
	if gotRun.Status != ports.RunStatusRunning || gotRun.NextRunSeq != 3 {
		t.Fatalf("got persisted run = %+v, want status=running next_run_seq=3", gotRun)
	}
	gotNodes, err := store2.ListNodesByRun(t.Context(), identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("list persisted nodes after restart: %v", err)
	}
	if len(gotNodes) != 1 || gotNodes[0].NodeID != nodeID || gotNodes[0].State != ports.NodeStateCompleted || gotNodes[0].LastAppliedRunSeq != 2 {
		t.Fatalf("got persisted nodes = %+v, want single completed node %s", gotNodes, nodeID)
	}

	cancel2()
	done2 = true
	waitRunErr(t, runErr2)
}

func TestReadinessReflectsCoreDBUnreachability(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "core.db")
	sockPath := filepath.Join(dir, "readiness.sock")

	db, err := sqlite.Open(t.Context(), dbPath)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close db: %v", err)
		}
	})

	ctx, cancel := context.WithCancel(t.Context())
	lis, err := grpcserver.Open(ctx, sockPath)
	if err != nil {
		cancel()
		t.Fatalf("open listener: %v", err)
	}
	t.Cleanup(func() {
		if err := lis.Close(); err != nil {
			t.Errorf("close listener: %v", err)
		}
	})

	srv := grpcserver.New(grpcserver.Config{
		Version:           "dev",
		ShutdownTimeout:   5 * time.Second,
		ReadyCheck:        db.PingContext,
		ControlPlaneStore: sqlite.NewControlPlaneStore(db),
	}, nil)

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ctx, lis.NetListener())
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-serveErr:
			if err != nil {
				t.Errorf("serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for Serve to return")
		}
	})

	conn, err := grpc.NewClient("unix://"+sockPath, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc new client: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("close conn: %v", err)
		}
	})

	callCtx, callCancel := context.WithTimeout(ctx, 5*time.Second)
	defer callCancel()

	healthClient := grpc_health_v1.NewHealthClient(conn)
	resp, err := healthClient.Check(callCtx, &grpc_health_v1.HealthCheckRequest{Service: ""}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("health check while db open: %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("status while db open = %v, want SERVING", resp.GetStatus())
	}

	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	resp, err = healthClient.Check(callCtx, &grpc_health_v1.HealthCheckRequest{Service: ""})
	if err != nil {
		t.Fatalf("health check while db closed returned gRPC error: %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("status while db closed = %v, want NOT_SERVING", resp.GetStatus())
	}
}
