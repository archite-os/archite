package outbox

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/archite-os/archite/server/internal/ports"
)

const (
	defaultPurgeInterval             = 15 * time.Second
	defaultOutboxDispatchedRetention = 1 * time.Minute
	defaultPurgeBatchSize            = 100
	minPurgeBatchSize                = 1
	maxPurgeBatchSize                = 500
	defaultMaxBatchesPerTick         = 10
	minMaxBatchesPerTick             = 1
	maxBatchesPerTick                = 100
)

type PurgerConfig struct {
	Interval                  time.Duration
	OutboxDispatchedRetention time.Duration
	BatchSize                 int
	MaxBatchesPerTick         int
	Now                       func() time.Time
	ExtraPurge                func(ctx context.Context, nowUs int64, batchSize int) (int64, error)
}

type PurgeStats struct {
	ReplayDeleted      int64
	OutboxDeleted      int64
	IdempotencyDeleted int64
	ExtraDeleted       int64
	Batches            int
}

type Purger struct {
	store  ports.OutboxPurgeStore
	cfg    PurgerConfig
	logger *slog.Logger
}

func NewPurger(store ports.OutboxPurgeStore, cfg PurgerConfig, logger *slog.Logger) *Purger {
	if cfg.Interval <= 0 {
		cfg.Interval = defaultPurgeInterval
	}
	if cfg.OutboxDispatchedRetention <= 0 {
		cfg.OutboxDispatchedRetention = defaultOutboxDispatchedRetention
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultPurgeBatchSize
	} else {
		cfg.BatchSize = min(max(cfg.BatchSize, minPurgeBatchSize), maxPurgeBatchSize)
	}
	if cfg.MaxBatchesPerTick <= 0 {
		cfg.MaxBatchesPerTick = defaultMaxBatchesPerTick
	} else {
		cfg.MaxBatchesPerTick = min(max(cfg.MaxBatchesPerTick, minMaxBatchesPerTick), maxBatchesPerTick)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Purger{
		store:  store,
		cfg:    cfg,
		logger: logger,
	}
}

func (p *Purger) Run(ctx context.Context) error {
	if p == nil || p.store == nil {
		return errors.New("outbox purger store must not be nil")
	}
	if ctx == nil {
		return errors.New("outbox purger context must not be nil")
	}
	if ctx.Err() != nil {
		return nil
	}

	ticker := time.NewTicker(p.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if _, err := p.PurgeOnce(ctx); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				p.logger.Error("outbox purge failed", "err", err)
			}
		}
	}
}

func (p *Purger) PurgeOnce(ctx context.Context) (PurgeStats, error) {
	if p == nil || p.store == nil {
		return PurgeStats{}, errors.New("outbox purger store must not be nil")
	}
	if ctx == nil {
		return PurgeStats{}, errors.New("outbox purger context must not be nil")
	}

	var stats PurgeStats
	for i := 0; i < p.cfg.MaxBatchesPerTick; i++ {
		select {
		case <-ctx.Done():
			return stats, nil
		default:
		}
		if p.store.HasHotWrites() {
			yieldTimer := time.NewTimer(hotWriteYieldDelay)
			select {
			case <-ctx.Done():
				yieldTimer.Stop()
				return stats, nil
			case <-yieldTimer.C:
			}
		}

		nowUs := p.cfg.Now().UTC().UnixMicro()
		replayDeleted, err := p.store.PurgeExpiredReplayBatch(ctx, nowUs, p.cfg.BatchSize)
		if err != nil {
			return stats, err
		}

		cutoffUs := nowUs - p.cfg.OutboxDispatchedRetention.Microseconds()
		outboxDeleted, err := p.store.PurgeDispatchedOutboxBatch(ctx, cutoffUs, p.cfg.BatchSize)
		if err != nil {
			return stats, err
		}

		idempotencyDeleted, err := p.store.PurgeExpiredIdempotencyBatch(ctx, nowUs, p.cfg.BatchSize)
		if err != nil {
			return stats, err
		}

		var extraDeleted int64
		if p.cfg.ExtraPurge != nil {
			extraDeleted, err = p.cfg.ExtraPurge(ctx, nowUs, p.cfg.BatchSize)
			if err != nil {
				return stats, err
			}
		}

		stats.ReplayDeleted += replayDeleted
		stats.OutboxDeleted += outboxDeleted
		stats.IdempotencyDeleted += idempotencyDeleted
		stats.ExtraDeleted += extraDeleted
		stats.Batches++

		if replayDeleted < int64(p.cfg.BatchSize) &&
			outboxDeleted < int64(p.cfg.BatchSize) &&
			idempotencyDeleted < int64(p.cfg.BatchSize) &&
			extraDeleted < int64(p.cfg.BatchSize) {
			break
		}
	}
	return stats, nil
}
