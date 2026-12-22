package grpcserver

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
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

func waitServeErr(t *testing.T, serveErr <-chan error) {
	t.Helper()
	select {
	case err := <-serveErr:
		if err != nil {
			t.Errorf("serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Errorf("timed out waiting for Serve to return")
	}
}

func TestCapabilitiesAndHealthOverUnixSocket(t *testing.T) {
	const testVersion = "test-version"
	sockPath := filepath.Join(t.TempDir(), "archite-test.sock")

	ctx, cancel := context.WithCancel(t.Context())
	lis, err := Open(ctx, sockPath)
	if err != nil {
		cancel()
		t.Fatalf("open listener: %v", err)
	}
	t.Cleanup(func() {
		if err := lis.Close(); err != nil {
			t.Errorf("close listener: %v", err)
		}
	})

	srv := New(Config{
		Version:         testVersion,
		ShutdownTimeout: 5 * time.Second,
	}, obs.New(obs.Config{
		Level:  slog.LevelError,
		Writer: io.Discard,
	}))

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ctx, lis.NetListener())
	}()

	servedDone := false
	t.Cleanup(func() {
		cancel()
		if !servedDone {
			waitServeErr(t, serveErr)
		}
	})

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
	if caps == nil {
		t.Fatalf("expected non-nil capabilities")
	}
	if caps.GetServerVersion() != testVersion {
		t.Fatalf("got server_version %q, want %q", caps.GetServerVersion(), testVersion)
	}
	if want := []string{"en"}; !slices.Equal(caps.GetSupportedLanguages(), want) {
		t.Fatalf("got supported_languages %v, want %v", caps.GetSupportedLanguages(), want)
	}

	cancel()
	servedDone = true
	waitServeErr(t, serveErr)

	postCtx, postCancel := context.WithTimeout(t.Context(), time.Second)
	defer postCancel()
	if postResp, err := healthClient.Check(postCtx, &grpc_health_v1.HealthCheckRequest{Service: ""}); err == nil {
		t.Fatalf("expected transport error after shutdown, got status %v", postResp.GetStatus())
	}
}

func TestNewEmptyVersionFallsBackToDev(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "default-version.sock")

	ctx, cancel := context.WithCancel(t.Context())
	lis, err := Open(ctx, sockPath)
	if err != nil {
		cancel()
		t.Fatalf("open listener: %v", err)
	}
	t.Cleanup(func() {
		if err := lis.Close(); err != nil {
			t.Errorf("close listener: %v", err)
		}
	})

	srv := New(Config{Version: "   "}, nil)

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
		t.Fatalf("grpc new client: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("conn close: %v", err)
		}
	})

	callCtx, callCancel := context.WithTimeout(ctx, 5*time.Second)
	defer callCancel()

	client := architev1.NewArchiteuthisServiceClient(conn)
	capResp, err := client.GetServerCapabilities(
		callCtx,
		&architev1.GetServerCapabilitiesRequest{},
		grpc.WaitForReady(true),
	)
	if err != nil {
		t.Fatalf("get server capabilities: %v", err)
	}
	if got := capResp.GetCapabilities().GetServerVersion(); got != defaultVersion {
		t.Fatalf("server_version = %q, want %q", got, defaultVersion)
	}
}

func TestNewHandlesNilLoggerNonPositiveTimeoutAndImmediateCancel(t *testing.T) {
	for _, timeout := range []time.Duration{0, -time.Second} {
		srv := New(Config{Version: "dev", ShutdownTimeout: timeout}, nil)
		if srv.shutdownTimeout != defaultShutdownTimeout {
			t.Fatalf("ShutdownTimeout(%v) -> %v, want %v", timeout, srv.shutdownTimeout, defaultShutdownTimeout)
		}
	}

	sockPath := filepath.Join(t.TempDir(), "immediate-cancel.sock")
	ctx, cancel := context.WithCancel(t.Context())
	lis, err := Open(ctx, sockPath)
	if err != nil {
		cancel()
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() {
		if err := lis.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	srv := New(Config{Version: "dev", ShutdownTimeout: 0}, nil)
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ctx, lis.NetListener())
	}()

	cancel()
	waitServeErr(t, serveErr)
}

type stubControlPlaneStore struct {
	ports.ControlPlaneStore
}

func TestControlPlaneStoreAccessor(t *testing.T) {
	if got := New(Config{}, nil).ControlPlaneStore(); got != nil {
		t.Fatalf("expected nil ControlPlaneStore by default, got %v", got)
	}
	store := &stubControlPlaneStore{}
	if got := New(Config{ControlPlaneStore: store}, nil).ControlPlaneStore(); got != store {
		t.Fatalf("got ControlPlaneStore %v, want %v", got, store)
	}
}

func TestReadinessHealthCheckAndWatch(t *testing.T) {
	sockPath := filepath.Join(t.TempDir(), "readiness.sock")

	ctx, cancel := context.WithCancel(t.Context())
	lis, err := Open(ctx, sockPath)
	if err != nil {
		cancel()
		t.Fatalf("open listener: %v", err)
	}
	t.Cleanup(func() {
		if err := lis.Close(); err != nil {
			t.Errorf("close listener: %v", err)
		}
	})

	var healthy atomic.Bool
	healthy.Store(true)

	srv := New(Config{
		Version:         "test",
		ShutdownTimeout: 5 * time.Second,
		ReadyCheck: func(context.Context) error {
			if !healthy.Load() {
				return errors.New("core db unreachable")
			}
			return nil
		},
	}, obs.New(obs.Config{
		Level:  slog.LevelError,
		Writer: io.Discard,
	}))

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ctx, lis.NetListener())
	}()
	servedDone := false
	t.Cleanup(func() {
		cancel()
		if !servedDone {
			waitServeErr(t, serveErr)
		}
	})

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

	// 1. Healthy -> SERVING.
	resp, err := healthClient.Check(callCtx, &grpc_health_v1.HealthCheckRequest{Service: ""}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("health check (healthy): %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("got status %v, want SERVING", resp.GetStatus())
	}

	// 2. Unhealthy -> NOT_SERVING with nil gRPC error.
	healthy.Store(false)
	resp, err = healthClient.Check(callCtx, &grpc_health_v1.HealthCheckRequest{Service: ""})
	if err != nil {
		t.Fatalf("health check (unhealthy) returned gRPC error: %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("got status %v, want NOT_SERVING", resp.GetStatus())
	}

	// 3. Recovered -> SERVING.
	healthy.Store(true)
	resp, err = healthClient.Check(callCtx, &grpc_health_v1.HealthCheckRequest{Service: ""})
	if err != nil {
		t.Fatalf("health check (recovered): %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("got status %v, want SERVING", resp.GetStatus())
	}

	// 4. List delegates cleanly.
	listResp, err := healthClient.List(callCtx, &grpc_health_v1.HealthListRequest{})
	if err != nil {
		t.Fatalf("health list: %v", err)
	}
	if status := listResp.GetStatuses()[""].GetStatus(); status != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("list status[\"\"] = %v, want SERVING", status)
	}

	// 5. Watch delegates to base health server and receives initial SERVING + NOT_SERVING on shutdown.
	watchCtx, watchCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer watchCancel()
	watchStream, err := healthClient.Watch(watchCtx, &grpc_health_v1.HealthCheckRequest{Service: ""})
	if err != nil {
		t.Fatalf("health watch: %v", err)
	}
	firstMsg, err := watchStream.Recv()
	if err != nil {
		t.Fatalf("watch recv initial: %v", err)
	}
	if firstMsg.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("watch initial status = %v, want SERVING", firstMsg.GetStatus())
	}

	// Trigger shutdown while watch stream is open; watch should observe NOT_SERVING before stream closes.
	srv.healthSrv.Shutdown()
	secondMsg, err := watchStream.Recv()
	if err != nil {
		t.Fatalf("watch recv shutdown: %v", err)
	}
	if secondMsg.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("watch shutdown status = %v, want NOT_SERVING", secondMsg.GetStatus())
	}
	watchCancel()

	// After Shutdown(), Check must stay NOT_SERVING even though ReadyCheck returns nil.
	resp, err = healthClient.Check(callCtx, &grpc_health_v1.HealthCheckRequest{Service: ""})
	if err != nil {
		t.Fatalf("health check after shutdown: %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("post-shutdown status = %v, want NOT_SERVING", resp.GetStatus())
	}

	cancel()
	servedDone = true
	waitServeErr(t, serveErr)
}

func TestReadinessHealthShutdownSkipsReadyCheck(t *testing.T) {
	var called atomic.Bool
	srv := New(Config{
		ReadyCheck: func(context.Context) error {
			called.Store(true)
			return nil
		},
	}, nil)

	srv.healthSrv.Shutdown()
	wrapper := &readinessHealthServer{
		base:       srv.healthSrv,
		readyCheck: func(context.Context) error { called.Store(true); return nil },
	}
	resp, err := wrapper.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{Service: ""})
	if err != nil {
		t.Fatalf("check after shutdown: %v", err)
	}
	if resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("got status %v, want NOT_SERVING", resp.GetStatus())
	}
	if called.Load() {
		t.Fatalf("expected ReadyCheck not to be called once health server is shut down")
	}
}

func TestReadinessHealthCheckRespectsContextCancellation(t *testing.T) {
	srv := New(Config{}, nil)

	wrapper := &readinessHealthServer{
		base: srv.healthSrv,
		readyCheck: func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Second):
				return nil
			}
		},
	}

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	start := time.Now()
	resp, err := wrapper.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: ""})
	elapsed := time.Since(start)

	if elapsed > time.Second {
		t.Fatalf("Check blocked for %v despite cancelled context (ReadyCheck ctx not propagated?)", elapsed)
	}
	if err == nil && resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("got status %v with nil error, want NOT_SERVING or non-nil error", resp.GetStatus())
	}
}
