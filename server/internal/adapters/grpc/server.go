package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"time"

	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	grpc_health_v1 "google.golang.org/grpc/health/grpc_health_v1"
)

const (
	defaultVersion         = "dev"
	defaultShutdownTimeout = 5 * time.Second
)

type Config struct {
	Version           string
	ShutdownTimeout   time.Duration
	ReadyCheck        func(context.Context) error
	ControlPlaneStore ports.ControlPlaneStore
}

type Server struct {
	grpcSrv         *grpc.Server
	healthSrv       *health.Server
	store           ports.ControlPlaneStore
	logger          *slog.Logger
	shutdownTimeout time.Duration
}

type readinessHealthServer struct {
	grpc_health_v1.UnimplementedHealthServer
	base       *health.Server
	readyCheck func(context.Context) error
}

func (h *readinessHealthServer) Check(ctx context.Context, req *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	resp, err := h.base.Check(ctx, req)
	if err != nil {
		return nil, err
	}
	if resp.GetStatus() == grpc_health_v1.HealthCheckResponse_SERVING && h.readyCheck != nil && h.readyCheck(ctx) != nil {
		resp = &grpc_health_v1.HealthCheckResponse{
			Status: grpc_health_v1.HealthCheckResponse_NOT_SERVING,
		}
	}
	return resp, nil
}

func (h *readinessHealthServer) List(ctx context.Context, req *grpc_health_v1.HealthListRequest) (*grpc_health_v1.HealthListResponse, error) {
	return h.base.List(ctx, req)
}

func (h *readinessHealthServer) Watch(req *grpc_health_v1.HealthCheckRequest, stream grpc.ServerStreamingServer[grpc_health_v1.HealthCheckResponse]) error {
	return h.base.Watch(req, stream)
}

func New(cfg Config, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	version := strings.TrimSpace(cfg.Version)
	if version == "" {
		version = defaultVersion
	}
	timeout := cfg.ShutdownTimeout
	if timeout <= 0 {
		timeout = defaultShutdownTimeout
	}

	srv := grpc.NewServer()
	healthSrv := health.NewServer()

	architev1.RegisterArchiteuthisServiceServer(srv, &architeuthisServer{
		version: version,
	})
	healthSrv.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(srv, &readinessHealthServer{
		base:       healthSrv,
		readyCheck: cfg.ReadyCheck,
	})

	return &Server{
		grpcSrv:         srv,
		healthSrv:       healthSrv,
		store:           cfg.ControlPlaneStore,
		logger:          logger,
		shutdownTimeout: timeout,
	}
}

func (s *Server) ControlPlaneStore() ports.ControlPlaneStore {
	return s.store
}

func (s *Server) Serve(ctx context.Context, lis net.Listener) error {
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- s.grpcSrv.Serve(lis)
	}()

	s.logger.Info("archite-server listening", "socket", lis.Addr().String())

	select {
	case err := <-serveErr:
		s.healthSrv.Shutdown()
		if err != nil {
			return fmt.Errorf("grpc serve: %w", err)
		}
		return nil
	case <-ctx.Done():
		s.logger.Info("archite-server shutting down")
		s.shutdown()
		if err := <-serveErr; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return fmt.Errorf("grpc serve: %w", err)
		}
		return nil
	}
}

func (s *Server) shutdown() {
	s.healthSrv.Shutdown()

	stopped := make(chan struct{})
	go func() {
		s.grpcSrv.GracefulStop()
		close(stopped)
	}()

	timer := time.NewTimer(s.shutdownTimeout)
	defer timer.Stop()

	select {
	case <-stopped:
	case <-timer.C:
		s.logger.Warn("graceful stop timed out; forcing stop")
		s.grpcSrv.Stop()
		<-stopped
	}
}
