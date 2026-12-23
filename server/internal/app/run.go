package app

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/archite-os/archite/server/internal/adapters/blob"
	"github.com/archite-os/archite/server/internal/adapters/cli"
	"github.com/archite-os/archite/server/internal/adapters/eventbus"
	"github.com/archite-os/archite/server/internal/adapters/gitws"
	grpcserver "github.com/archite-os/archite/server/internal/adapters/grpc"
	"github.com/archite-os/archite/server/internal/adapters/outbox"
	"github.com/archite-os/archite/server/internal/adapters/runner"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/config"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

type Runtime struct {
	Store      *sqlite.ControlPlaneStore
	Bus        *eventbus.Bus
	Dispatcher *outbox.Dispatcher
	Purger     *outbox.Purger
	CLI        *cli.Registry
	Worktrees  *gitws.Manager
	Logs       *blob.LogStore
	Runner     *runner.LocalProvider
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
	runnerCfg, err := resolveRunnerConfig(cfg, coreDBPath)
	if err != nil {
		return err
	}

	cliRegistry, err := cli.NewRegistry(cli.Config{
		AdaptersDir:   runnerCfg.AdaptersDir,
		EnvLookup:     os.LookupEnv,
		VerifyTimeout: cli.DefaultVerifyTimeout,
	}, logger)
	if err != nil {
		return fmt.Errorf("init cli registry: %w", err)
	}

	worktreeMgr, err := gitws.NewManager(runnerCfg.WorkspacesRoot, runnerCfg.WorktreeTimeout)
	if err != nil {
		return fmt.Errorf("init worktree manager: %w", err)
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

	// Acquire single-instance flock via Open before starting background workers.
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

	logStore, err := blob.NewLogStore(runnerCfg.LogsDir, store, runnerCfg.LogRetention, runnerCfg.MaxLogChunkBytes)
	if err != nil {
		_ = bus.Close()
		return fmt.Errorf("init log store: %w", err)
	}
	defer func() {
		if closeErr := logStore.Close(); closeErr != nil {
			logger.Warn("failed to close log store", "err", closeErr)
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
		ExtraPurge:                logStore.PurgeExpired,
	}, logger)

	providerCfg := runner.DefaultConfig()
	providerCfg.WorktreeTimeout = runnerCfg.WorktreeTimeout
	providerCfg.GraceTimeout = runnerCfg.GraceTimeout
	providerCfg.LogFlushInterval = runnerCfg.LogFlushInterval
	providerCfg.MaxLogChunkBytes = runnerCfg.MaxLogChunkBytes

	localProvider, err := runner.NewLocalProvider(runner.Dependencies{
		ControlPlane: store,
		RunControl:   store,
		ExecutionRun: dispatchableExecutionRunStore{store: store},
		Attempts:     store,
		Adapters:     cliRegistry,
		Worktrees:    worktreeMgr,
		Logs:         logStore,
	}, providerCfg, logger)
	if err != nil {
		_ = bus.Close()
		return fmt.Errorf("init local runner: %w", err)
	}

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

	if err := localProvider.Start(bgCtx); err != nil {
		bgCancel()
		bgWG.Wait()
		_ = bus.Close()
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("start local runner: %w", err)
	}
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		localProvider.Wait()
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
			CLI:        cliRegistry,
			Worktrees:  worktreeMgr,
			Logs:       logStore,
			Runner:     localProvider,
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
		LogStore:          logStore,
		RunDispatcher:     localProvider,
		StreamSendTimeout: runnerCfg.StreamSendTimeout,
	}, logger)

	if err := srv.Serve(ctx, lis.NetListener()); err != nil {
		return fmt.Errorf("run grpc server: %w", err)
	}
	return nil
}

type dispatchableExecutionRunStore struct {
	store ports.ExecutionRunStore
}

func (s dispatchableExecutionRunStore) SetRunBaseSHA(
	ctx context.Context,
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
	baseSHA string,
	updatedAtUs int64,
) error {
	return s.store.SetRunBaseSHA(ctx, tenantID, runID, baseSHA, updatedAtUs)
}

func (s dispatchableExecutionRunStore) ListQueuedDispatchableRuns(ctx context.Context) ([]ports.RunSummary, error) {
	return s.store.ListQueuedDispatchableRuns(ctx)
}

func (s dispatchableExecutionRunStore) ListOrphanedRunningRuns(ctx context.Context) ([]ports.RunSummary, error) {
	runs, err := s.store.ListOrphanedRunningRuns(ctx)
	if err != nil {
		return nil, err
	}
	filtered := runs[:0]
	for _, r := range runs {
		// Only recover runs owned by LocalProvider; targetless legacy CreateRun rows stay untouched.
		if strings.TrimSpace(r.AdapterID) == "" || strings.TrimSpace(r.RepoPath) == "" {
			continue
		}
		filtered = append(filtered, r)
	}
	return filtered, nil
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

func resolveRunnerConfig(cfg config.Config, coreDBPath string) (config.RunnerConfig, error) {
	rc := cfg.Runner
	defs := config.DefaultRunnerConfig()

	if rc.WorktreeTimeout < 0 {
		return config.RunnerConfig{}, fmt.Errorf("%w: runner worktree_timeout must be >= 0", ports.ErrInvalidInput)
	}
	if rc.GraceTimeout < 0 {
		return config.RunnerConfig{}, fmt.Errorf("%w: runner grace_timeout must be >= 0", ports.ErrInvalidInput)
	}
	if rc.StreamSendTimeout < 0 {
		return config.RunnerConfig{}, fmt.Errorf("%w: runner stream_send_timeout must be >= 0", ports.ErrInvalidInput)
	}
	if rc.LogFlushInterval < 0 {
		return config.RunnerConfig{}, fmt.Errorf("%w: runner log_flush_interval must be >= 0", ports.ErrInvalidInput)
	}
	if rc.MaxLogChunkBytes < 0 || rc.MaxLogChunkBytes > ports.MaxLogChunkBytes {
		return config.RunnerConfig{}, fmt.Errorf("%w: runner max_log_chunk_bytes must be in [0, %d]", ports.ErrInvalidInput, ports.MaxLogChunkBytes)
	}
	if rc.LogRetention < 0 {
		return config.RunnerConfig{}, fmt.Errorf("%w: runner log_retention must be >= 0", ports.ErrInvalidInput)
	}

	if rc.WorktreeTimeout == 0 {
		rc.WorktreeTimeout = defs.WorktreeTimeout
	}
	if rc.GraceTimeout == 0 {
		rc.GraceTimeout = defs.GraceTimeout
	}
	if rc.StreamSendTimeout == 0 {
		rc.StreamSendTimeout = defs.StreamSendTimeout
	}
	if rc.LogFlushInterval == 0 {
		rc.LogFlushInterval = defs.LogFlushInterval
	}
	if rc.MaxLogChunkBytes == 0 {
		rc.MaxLogChunkBytes = defs.MaxLogChunkBytes
	}
	if rc.LogRetention == 0 {
		rc.LogRetention = defs.LogRetention
	}

	baseDir := strings.TrimSpace(cfg.DataDir)
	if baseDir == "" {
		baseDir = filepath.Dir(coreDBPath)
	}
	if strings.TrimSpace(rc.WorkspacesRoot) == "" {
		rc.WorkspacesRoot = filepath.Join(baseDir, "workspaces")
	}
	if strings.TrimSpace(rc.LogsDir) == "" {
		rc.LogsDir = filepath.Join(baseDir, "logs")
	}
	return rc, nil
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
