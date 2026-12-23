package app

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"

	"github.com/archite-os/archite/server/internal/adapters/eventbus"
	grpcserver "github.com/archite-os/archite/server/internal/adapters/grpc"
	"github.com/archite-os/archite/server/internal/adapters/outbox"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/config"
	"github.com/archite-os/archite/server/internal/ports"
)

type Runtime struct {
	Store      *sqlite.ControlPlaneStore
	Bus        *eventbus.Bus
	Dispatcher *outbox.Dispatcher
	Purger     *outbox.Purger
}

type Options struct {
	OutboxSink ports.OutboxSink
	OnReady    func(Runtime)
}

func Run(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	return RunWithOptions(ctx, cfg, logger, Options{})
}

func RunWithOptions(ctx context.Context, cfg config.Config, logger *slog.Logger, opts Options) (runErr error) {
	if ctx == nil {
		return fmt.Errorf("%w: context must not be nil", ports.ErrInvalidInput)
	}
	if ctx.Err() != nil {
		return nil
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	if err := validateOutboxConfig(cfg.Outbox); err != nil {
		return err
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

	store := sqlite.NewControlPlaneStoreWithOptions(db, sqlite.WithDefaultMaxOutboxPending(cfg.Outbox.MaxPending))
	bus := eventbus.New(eventbus.Config{BufferSize: cfg.Outbox.EventBusBufferSize})

	// Acquire single-instance flock via Open before starting background outbox workers.
	lis, err := grpcserver.Open(ctx, cfg.SocketPath)
	if err != nil {
		_ = bus.Close()
		return err
	}
	defer func() {
		if closeErr := lis.Close(); closeErr != nil {
			logger.Warn("failed to close listener", "socket", cfg.SocketPath, "err", closeErr)
		}
	}()

	dispatcher := outbox.NewDispatcher(store, bus, outbox.DispatcherConfig{
		BatchSize:      cfg.Outbox.BatchSize,
		PollInterval:   cfg.Outbox.PollInterval,
		BaseRetryDelay: cfg.Outbox.RetryBase,
		MaxRetryDelay:  cfg.Outbox.RetryMax,
		Sink:           opts.OutboxSink,
	}, logger)
	store.SetOutboxWakeup(dispatcher.Notify)

	purger := outbox.NewPurger(store, outbox.PurgerConfig{
		Interval:                  cfg.Outbox.PurgeInterval,
		OutboxDispatchedRetention: cfg.Outbox.OutboxDispatchedRetention,
		BatchSize:                 cfg.Outbox.BatchSize,
	}, logger)

	bgCtx, bgCancel := context.WithCancel(ctx)
	var bgWG sync.WaitGroup
	bgWG.Add(2)
	go func() {
		defer bgWG.Done()
		if err := dispatcher.Run(bgCtx); err != nil && bgCtx.Err() == nil {
			logger.Error("outbox dispatcher exited with error", "err", err)
		}
	}()
	go func() {
		defer bgWG.Done()
		if err := purger.Run(bgCtx); err != nil && bgCtx.Err() == nil {
			logger.Error("outbox purger exited with error", "err", err)
		}
	}()
	defer func() {
		bgCancel()
		bgWG.Wait()
		_ = bus.Close()
	}()

	if opts.OnReady != nil {
		opts.OnReady(Runtime{
			Store:      store,
			Bus:        bus,
			Dispatcher: dispatcher,
			Purger:     purger,
		})
	}

	srv := grpcserver.New(grpcserver.Config{
		Version:           cfg.Version,
		ShutdownTimeout:   cfg.ShutdownTimeout,
		ReadyCheck:        db.PingContext,
		ControlPlaneStore: store,
		ReplayRetention:   cfg.Outbox.ReplayRetention,
		MaxOutboxPending:  cfg.Outbox.MaxPending,
		EventBus:          bus,
		IdempotencyStore:  store,
		RunControlStore:   store,
		SnapshotStore:     store,
	}, logger)

	if err := srv.Serve(ctx, lis.NetListener()); err != nil {
		return fmt.Errorf("run grpc server: %w", err)
	}
	return nil
}

func validateOutboxConfig(cfg config.OutboxConfig) error {
	if cfg.PollInterval < 0 {
		return fmt.Errorf("%w: outbox poll_interval must be >= 0", ports.ErrInvalidInput)
	}
	if cfg.PurgeInterval < 0 {
		return fmt.Errorf("%w: outbox purge_interval must be >= 0", ports.ErrInvalidInput)
	}
	if cfg.OutboxDispatchedRetention < 0 {
		return fmt.Errorf("%w: outbox dispatched_retention must be >= 0", ports.ErrInvalidInput)
	}
	if cfg.ReplayRetention < 0 || (cfg.ReplayRetention > 0 && cfg.ReplayRetention < ports.MinReplayRetention) {
		return fmt.Errorf("%w: replay_retention must be 0 or >= %v", ports.ErrInvalidInput, ports.MinReplayRetention)
	}
	if cfg.MaxPending < 0 {
		return fmt.Errorf("%w: outbox max_pending must be >= 0", ports.ErrInvalidInput)
	}
	if cfg.BatchSize < 0 {
		return fmt.Errorf("%w: outbox batch_size must be >= 0", ports.ErrInvalidInput)
	}
	if cfg.RetryBase < 0 {
		return fmt.Errorf("%w: outbox retry_base must be >= 0", ports.ErrInvalidInput)
	}
	if cfg.RetryMax < 0 {
		return fmt.Errorf("%w: outbox retry_max must be >= 0", ports.ErrInvalidInput)
	}
	if cfg.EventBusBufferSize < 0 {
		return fmt.Errorf("%w: eventbus buffer_size must be >= 0", ports.ErrInvalidInput)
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
