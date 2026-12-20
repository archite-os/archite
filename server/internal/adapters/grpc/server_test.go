package grpcserver

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"testing"
	"time"

	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/obs"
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
