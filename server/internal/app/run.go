package app

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"

	grpcserver "github.com/archite-os/archite/server/internal/adapters/grpc"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/config"
	"github.com/archite-os/archite/server/internal/ports"
)

func Run(ctx context.Context, cfg config.Config, logger *slog.Logger) (runErr error) {
	if ctx.Err() != nil {
		return nil
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	coreDBPath, err := resolveCoreDBPath(cfg)
	if err != nil {
		return err
	}

	db, err := sqlite.Open(ctx, coreDBPath)
	if err != nil {
		return fmt.Errorf("open core db: %w", err)
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			logger.Warn("failed to close core db", "path", coreDBPath, "err", closeErr)
			if runErr == nil {
				runErr = fmt.Errorf("close core db: %w", closeErr)
			}
		}
	}()

	if err := migrations.Migrate(ctx, db); err != nil {
		return fmt.Errorf("migrate core db: %w", err)
	}
	if err := migrations.SeedSystemTenants(ctx, db); err != nil {
		return fmt.Errorf("seed system tenants: %w", err)
	}

	store := sqlite.NewControlPlaneStore(db)

	lis, err := grpcserver.Open(ctx, cfg.SocketPath)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := lis.Close(); closeErr != nil {
			logger.Warn("failed to close listener", "socket", cfg.SocketPath, "err", closeErr)
		}
	}()

	srv := grpcserver.New(grpcserver.Config{
		Version:           cfg.Version,
		ShutdownTimeout:   cfg.ShutdownTimeout,
		ReadyCheck:        db.PingContext,
		ControlPlaneStore: store,
	}, logger)

	if err := srv.Serve(ctx, lis.NetListener()); err != nil {
		return fmt.Errorf("run grpc server: %w", err)
	}
	return nil
}

func resolveCoreDBPath(cfg config.Config) (string, error) {
	if p := strings.TrimSpace(cfg.CoreDBPath); p != "" {
		if !filepath.IsAbs(p) {
			return "", fmt.Errorf("%w: core db path must be absolute: %q", ports.ErrInvalidInput, p)
		}
		return p, nil
	}
	if dir := strings.TrimSpace(cfg.DataDir); dir != "" {
		if !filepath.IsAbs(dir) {
			return "", fmt.Errorf("%w: data dir must be absolute: %q", ports.ErrInvalidInput, dir)
		}
		return filepath.Join(dir, "core.db"), nil
	}
	return "", fmt.Errorf("%w: core db path is required", ports.ErrInvalidInput)
}
