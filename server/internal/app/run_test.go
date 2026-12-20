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
	"github.com/archite-os/archite/server/internal/config"
	"github.com/archite-os/archite/server/internal/obs"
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
