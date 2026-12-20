package app

import (
	"context"
	"fmt"
	"log/slog"

	grpcserver "github.com/archite-os/archite/server/internal/adapters/grpc"
	"github.com/archite-os/archite/server/internal/config"
)

func Run(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	if ctx.Err() != nil {
		return nil
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	lis, err := grpcserver.Open(ctx, cfg.SocketPath)
	if err != nil {
		return err
	}
	defer func() {
		if err := lis.Close(); err != nil {
			logger.Warn("failed to close listener", "socket", cfg.SocketPath, "err", err)
		}
	}()

	srv := grpcserver.New(grpcserver.Config{
		Version:         cfg.Version,
		ShutdownTimeout: cfg.ShutdownTimeout,
	}, logger)

	if err := srv.Serve(ctx, lis.NetListener()); err != nil {
		return fmt.Errorf("run grpc server: %w", err)
	}
	return nil
}
