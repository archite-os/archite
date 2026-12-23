package outbox

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

const (
	defaultBatchSize      = 64
	maxBatchSize          = 200
	defaultPollInterval   = 250 * time.Millisecond
	defaultBaseRetryDelay = 100 * time.Millisecond
	defaultMaxRetryDelay  = 30 * time.Second
	defaultJitterRatio    = 0.2
	maxJitterRatio        = 0.5
	hotWriteYieldDelay    = 2 * time.Millisecond
	maxLastErrorBytes     = 1024
)

type DispatcherConfig struct {
	BatchSize      int
	PollInterval   time.Duration
	BaseRetryDelay time.Duration
	MaxRetryDelay  time.Duration
	JitterRatio    float64
	Now            func() time.Time
	RandFloat64    func() float64
	Sink           ports.OutboxSink
}

type Dispatcher struct {
	store     ports.OutboxStore
	publisher ports.EventPublisher
	cfg       DispatcherConfig
	logger    *slog.Logger
	wakeupCh  chan struct{}
}

type runKey struct {
	tenantID identity.TenantID
	runID    identity.BinaryUUID
}

func NewDispatcher(
	store ports.OutboxStore,
	publisher ports.EventPublisher,
	cfg DispatcherConfig,
	logger *slog.Logger,
) *Dispatcher {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = defaultBatchSize
	} else if cfg.BatchSize > maxBatchSize {
		cfg.BatchSize = maxBatchSize
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.MaxRetryDelay <= 0 {
		cfg.MaxRetryDelay = defaultMaxRetryDelay
	}
	if cfg.BaseRetryDelay <= 0 {
		cfg.BaseRetryDelay = defaultBaseRetryDelay
	}
	if cfg.BaseRetryDelay > cfg.MaxRetryDelay {
		cfg.BaseRetryDelay = cfg.MaxRetryDelay
	}
	switch {
	case math.IsNaN(cfg.JitterRatio) || cfg.JitterRatio == 0:
		cfg.JitterRatio = defaultJitterRatio
	case cfg.JitterRatio < 0:
		cfg.JitterRatio = 0
	case cfg.JitterRatio > maxJitterRatio:
		cfg.JitterRatio = maxJitterRatio
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.RandFloat64 == nil {
		cfg.RandFloat64 = cryptoRandFloat64
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Dispatcher{
		store:     store,
		publisher: publisher,
		cfg:       cfg,
		logger:    logger,
		wakeupCh:  make(chan struct{}, 1),
	}
}

func (d *Dispatcher) Notify() {
	if d == nil {
		return
	}
	select {
	case d.wakeupCh <- struct{}{}:
	default:
	}
}

func (d *Dispatcher) Run(ctx context.Context) error {
	if d == nil || d.store == nil {
		return errors.New("outbox dispatcher store must not be nil")
	}
	if ctx == nil {
		return errors.New("outbox dispatcher context must not be nil")
	}
	if ctx.Err() != nil {
		return nil
	}

	timer := time.NewTimer(d.cfg.PollInterval)
	defer timer.Stop()

	for {
		processed, waitDur, err := d.flushOnce(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			d.logger.Error("outbox flush failed", "err", err)
			waitDur = d.cfg.PollInterval
		}

		// Drain immediately on full batch, yielding briefly only when Tier 0 writers queue.
		if err == nil && processed >= d.cfg.BatchSize {
			if d.store.HasHotWrites() {
				yieldTimer := time.NewTimer(hotWriteYieldDelay)
				select {
				case <-ctx.Done():
					yieldTimer.Stop()
					return nil
				case <-yieldTimer.C:
				}
			}
			continue
		}

		timer.Reset(waitDur)
		select {
		case <-ctx.Done():
			return nil
		case <-d.wakeupCh:
		case <-timer.C:
		}
	}
}

func (d *Dispatcher) FlushOnce(ctx context.Context) (int, error) {
	if d == nil || d.store == nil {
		return 0, errors.New("outbox dispatcher store must not be nil")
	}
	if ctx == nil {
		return 0, errors.New("outbox dispatcher context must not be nil")
	}
	processed, _, err := d.flushOnce(ctx)
	return processed, err
}

func (d *Dispatcher) flushOnce(ctx context.Context) (int, time.Duration, error) {
	nowUs := d.cfg.Now().UTC().UnixMicro()
	records, err := d.store.FetchDueOutboxBatch(ctx, nowUs, d.cfg.BatchSize)
	if err != nil {
		return 0, d.cfg.PollInterval, err
	}
	if len(records) == 0 {
		return 0, d.cfg.PollInterval, nil
	}

	// Enforce per-run sequence ordering inside batch regardless of store ordering.
	slices.SortStableFunc(records, func(a, b ports.OutboxRecord) int {
		at, bt := a.Event.TenantID.Bytes(), b.Event.TenantID.Bytes()
		if c := bytes.Compare(at[:], bt[:]); c != 0 {
			return c
		}
		ar, br := a.Event.RunID.Bytes(), b.Event.RunID.Bytes()
		if c := bytes.Compare(ar[:], br[:]); c != 0 {
			return c
		}
		return cmp.Compare(a.Event.RunSeq, b.Event.RunSeq)
	})

	outcomes := make([]ports.OutboxOutcome, 0, len(records))
	toPublish := make([]ports.Event, 0, len(records))
	blockedRuns := make(map[runKey]struct{})
	var earliestRetryAtUs int64
	hasRetry := false

	for _, rec := range records {
		if ctx.Err() != nil {
			break
		}

		rk := runKey{tenantID: rec.Event.TenantID, runID: rec.Event.RunID}
		if _, blocked := blockedRuns[rk]; blocked {
			continue
		}

		if valErr := validateOutboxEvent(rec.Event); valErr != nil {
			lastErr := truncateError(valErr.Error())
			d.logger.Error("outbox event quarantined due to invalid record",
				"event_id", rec.Event.EventID.String(),
				"tenant_id", rec.Event.TenantID.String(),
				"run_id", rec.Event.RunID.String(),
				"run_seq", rec.Event.RunSeq,
				"event_type", rec.Event.EventType,
				"attempts", rec.Attempts+1,
				"err", lastErr,
			)
			outcomes = append(outcomes, ports.OutboxOutcome{
				EventID:   rec.Event.EventID,
				Kind:      ports.OutcomeQuarantined,
				LastError: lastErr,
			})
			continue
		}

		if d.cfg.Sink != nil {
			if deliverErr := d.cfg.Sink.Deliver(ctx, rec.Event); deliverErr != nil {
				if ctx.Err() != nil && errors.Is(deliverErr, ctx.Err()) {
					break
				}
				if errors.Is(deliverErr, ports.ErrPermanent) {
					lastErr := truncateError(deliverErr.Error())
					d.logger.Error("outbox event quarantined due to permanent sink error",
						"event_id", rec.Event.EventID.String(),
						"tenant_id", rec.Event.TenantID.String(),
						"run_id", rec.Event.RunID.String(),
						"run_seq", rec.Event.RunSeq,
						"event_type", rec.Event.EventType,
						"attempts", rec.Attempts+1,
						"err", lastErr,
					)
					outcomes = append(outcomes, ports.OutboxOutcome{
						EventID:   rec.Event.EventID,
						Kind:      ports.OutcomeQuarantined,
						LastError: lastErr,
					})
					continue
				}

				backoffDelay := d.computeBackoff(rec.Attempts)
				nextAttemptAtUs := nowUs + backoffDelay.Microseconds()
				if !hasRetry || nextAttemptAtUs < earliestRetryAtUs {
					earliestRetryAtUs = nextAttemptAtUs
					hasRetry = true
				}
				blockedRuns[rk] = struct{}{}
				lastErr := truncateError(deliverErr.Error())
				d.logger.Warn("outbox delivery failed; retrying",
					"event_id", rec.Event.EventID.String(),
					"tenant_id", rec.Event.TenantID.String(),
					"run_id", rec.Event.RunID.String(),
					"run_seq", rec.Event.RunSeq,
					"event_type", rec.Event.EventType,
					"attempts", rec.Attempts+1,
					"backoff", backoffDelay,
					"err", lastErr,
				)
				outcomes = append(outcomes, ports.OutboxOutcome{
					EventID:         rec.Event.EventID,
					Kind:            ports.OutcomeRetry,
					NextAttemptAtUs: nextAttemptAtUs,
					LastError:       lastErr,
				})
				continue
			}
		}

		outcomes = append(outcomes, ports.OutboxOutcome{
			EventID:        rec.Event.EventID,
			Kind:           ports.OutcomeDispatched,
			DispatchedAtUs: nowUs,
		})
		toPublish = append(toPublish, rec.Event)
	}

	if len(outcomes) == 0 {
		return 0, d.cfg.PollInterval, ctx.Err()
	}

	if err := d.store.ApplyOutboxBatchOutcomes(ctx, outcomes); err != nil {
		return 0, d.cfg.PollInterval, err
	}

	// Publish strictly after DB commit so live subscribers never observe uncommitted state.
	if d.publisher != nil {
		for _, ev := range toPublish {
			if err := d.publisher.Publish(ev); err != nil {
				if ctx.Err() == nil {
					d.logger.Debug("outbox event publish skipped",
						"event_id", ev.EventID.String(),
						"run_id", ev.RunID.String(),
						"run_seq", ev.RunSeq,
						"err", err,
					)
				}
				break
			}
		}
	}

	waitDur := d.cfg.PollInterval
	if hasRetry {
		nowAfterUs := d.cfg.Now().UTC().UnixMicro()
		rem := time.Duration(earliestRetryAtUs-nowAfterUs) * time.Microsecond
		if rem < 0 {
			rem = 0
		}
		if rem < waitDur {
			waitDur = rem
		}
	}
	return len(outcomes), waitDur, nil
}

func (d *Dispatcher) computeBackoff(attempts int64) time.Duration {
	base := d.cfg.BaseRetryDelay
	maxDelay := d.cfg.MaxRetryDelay
	delay := base
	// Bounded doubling avoids shift overflow and uint casts on large attempt counts.
	for i := int64(0); i < attempts && delay < maxDelay; i++ {
		if delay > maxDelay/2 {
			delay = maxDelay
			break
		}
		delay *= 2
	}

	r := d.cfg.RandFloat64()
	if math.IsNaN(r) || r < 0 {
		r = 0
	} else if r >= 1 {
		r = math.Nextafter(1.0, 0.0)
	}

	factor := 1.0 + d.cfg.JitterRatio*(2.0*r-1.0)
	scaled := float64(delay) * factor
	if math.IsNaN(scaled) || scaled <= 0 {
		return 0
	}
	if scaled >= float64(maxDelay) {
		return maxDelay
	}
	return time.Duration(scaled)
}

func validateOutboxEvent(ev ports.Event) error {
	if err := ev.EventID.Validate(); err != nil {
		return fmt.Errorf("invalid event_id: %w", err)
	}
	if err := ev.TenantID.BinaryUUID().Validate(); err != nil {
		return fmt.Errorf("invalid tenant_id: %w", err)
	}
	if err := ev.RunID.Validate(); err != nil {
		return fmt.Errorf("invalid run_id: %w", err)
	}
	if ev.RunSeq < 1 {
		return fmt.Errorf("invalid run_seq %d", ev.RunSeq)
	}
	if ev.EventType == "" {
		return errors.New("empty event_type")
	}
	return nil
}

func truncateError(msg string) string {
	if len(msg) <= maxLastErrorBytes {
		return msg
	}
	const suffix = "..."
	limit := maxLastErrorBytes - len(suffix)
	for limit > 0 && !utf8.RuneStart(msg[limit]) {
		limit--
	}
	return msg[:limit] + suffix
}

func cryptoRandFloat64() float64 {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0.5
	}
	v := binary.BigEndian.Uint64(buf[:]) >> 11
	return float64(v) / float64(uint64(1)<<53)
}
