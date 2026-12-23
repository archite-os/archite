package eventbus

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

const defaultBufferSize = 64

var ErrBusClosed = errors.New("event bus closed")

var _ ports.EventPublisher = (*Bus)(nil)

type Config struct {
	BufferSize int
}

type runKey struct {
	tenantID identity.TenantID
	runID    identity.BinaryUUID
}

type Bus struct {
	mu         sync.RWMutex
	closed     bool
	bufferSize int
	allSubs    map[uint64]*Subscription
	runSubs    map[runKey]map[uint64]*Subscription
	nextID     uint64
}

func New(cfg Config) *Bus {
	bufSize := cfg.BufferSize
	if bufSize <= 0 {
		bufSize = defaultBufferSize
	}
	return &Bus{
		bufferSize: bufSize,
		allSubs:    make(map[uint64]*Subscription),
		runSubs:    make(map[runKey]map[uint64]*Subscription),
	}
}

func (b *Bus) SubscribeAll() (*Subscription, error) {
	if b == nil {
		return nil, ErrBusClosed
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrBusClosed
	}

	b.nextID++
	sub := newSubscription(b, b.nextID, runKey{}, true, b.bufferSize)
	b.allSubs[sub.id] = sub
	return sub, nil
}

func (b *Bus) SubscribeRun(tenantID identity.TenantID, runID identity.BinaryUUID) (*Subscription, error) {
	if b == nil {
		return nil, ErrBusClosed
	}
	if err := tenantID.BinaryUUID().Validate(); err != nil {
		return nil, fmt.Errorf("%w: invalid tenant_id: %w", ports.ErrInvalidInput, err)
	}
	if err := runID.Validate(); err != nil {
		return nil, fmt.Errorf("%w: invalid run_id: %w", ports.ErrInvalidInput, err)
	}

	key := runKey{tenantID: tenantID, runID: runID}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrBusClosed
	}

	b.nextID++
	sub := newSubscription(b, b.nextID, key, false, b.bufferSize)
	subs := b.runSubs[key]
	if subs == nil {
		subs = make(map[uint64]*Subscription)
		b.runSubs[key] = subs
	}
	subs[sub.id] = sub
	return sub, nil
}

func (b *Bus) Publish(ev ports.Event) error {
	if b == nil {
		return ErrBusClosed
	}

	// Fail closed on invalid identifiers. Mirrors SubscribeRun validation so
	// wildcard subscribers never observe events with zero/undefined tenant or
	// run IDs.
	if err := ev.TenantID.BinaryUUID().Validate(); err != nil {
		return fmt.Errorf("%w: invalid tenant_id: %w", ports.ErrInvalidInput, err)
	}
	if err := ev.RunID.Validate(); err != nil {
		return fmt.Errorf("%w: invalid run_id: %w", ports.ErrInvalidInput, err)
	}

	// Defensive copy of Payload so caller mutations after Publish cannot
	// corrupt queued events. One copy shared by all subscribers.
	if len(ev.Payload) > 0 {
		ev.Payload = append([]byte(nil), ev.Payload...)
	}

	// RLock keeps sub channels open for duration of non-blocking sends; Close acquires Lock first.
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return ErrBusClosed
	}

	key := runKey{tenantID: ev.TenantID, runID: ev.RunID}
	for _, sub := range b.runSubs[key] {
		sub.deliver(ev)
	}
	for _, sub := range b.allSubs {
		sub.deliver(ev)
	}
	return nil
}

func (b *Bus) Close() error {
	if b == nil {
		return nil
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true

	subs := make([]*Subscription, 0, len(b.allSubs)+len(b.runSubs))
	for _, sub := range b.allSubs {
		subs = append(subs, sub)
	}
	for _, runMap := range b.runSubs {
		for _, sub := range runMap {
			subs = append(subs, sub)
		}
	}
	clear(b.allSubs)
	clear(b.runSubs)
	b.mu.Unlock()

	// Close outside b.mu so concurrent Subscription.Close never inverts lock order with closeOnce.
	for _, sub := range subs {
		sub.closeChannels()
	}
	return nil
}

func (b *Bus) removeSubscription(s *Subscription) {
	b.mu.Lock()
	if !b.closed {
		if s.wildcard {
			delete(b.allSubs, s.id)
		} else if subs := b.runSubs[s.key]; subs != nil {
			delete(subs, s.id)
			if len(subs) == 0 {
				delete(b.runSubs, s.key)
			}
		}
	}
	b.mu.Unlock()
}

type Subscription struct {
	bus            *Bus
	id             uint64
	key            runKey
	wildcard       bool
	events         chan ports.Event
	resyncCh       chan struct{}
	resyncRequired atomic.Bool
	droppedCount   atomic.Uint64
	closeOnce      sync.Once
}

func newSubscription(bus *Bus, id uint64, key runKey, wildcard bool, bufferSize int) *Subscription {
	return &Subscription{
		bus:      bus,
		id:       id,
		key:      key,
		wildcard: wildcard,
		events:   make(chan ports.Event, bufferSize),
		resyncCh: make(chan struct{}, 1),
	}
}

func (s *Subscription) Events() <-chan ports.Event {
	return s.events
}

func (s *Subscription) Resync() <-chan struct{} {
	return s.resyncCh
}

func (s *Subscription) ResyncRequired() bool {
	return s.resyncRequired.Load()
}

func (s *Subscription) DroppedCount() uint64 {
	return s.droppedCount.Load()
}

func (s *Subscription) Close() {
	if s == nil {
		return
	}
	// Unlink under b.mu before closeOnce.Do so in-flight Publish RLock drains before channel close.
	if s.bus != nil {
		s.bus.removeSubscription(s)
	}
	s.closeChannels()
}

func (s *Subscription) deliver(ev ports.Event) {
	select {
	case s.events <- ev:
	default:
		s.markSlow()
	}
}

func (s *Subscription) markSlow() {
	s.droppedCount.Add(1)
	s.resyncRequired.Store(true)
	select {
	case s.resyncCh <- struct{}{}:
	default:
	}
}

func (s *Subscription) closeChannels() {
	s.closeOnce.Do(func() {
		close(s.events)
		close(s.resyncCh)
	})
}
