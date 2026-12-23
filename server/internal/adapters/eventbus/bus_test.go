package eventbus_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/archite-os/archite/server/internal/adapters/eventbus"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func mustUUIDv7(t *testing.T) identity.BinaryUUID {
	t.Helper()
	id, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	return id
}

func mustTenantID(t *testing.T) identity.TenantID {
	t.Helper()
	id := mustUUIDv7(t)
	tid, err := identity.TenantIDFromBytes(id[:])
	if err != nil {
		t.Fatalf("TenantIDFromBytes: %v", err)
	}
	return tid
}

func makeEvent(t *testing.T, tenantID identity.TenantID, runID identity.BinaryUUID, seq int64) ports.Event {
	t.Helper()
	return ports.Event{
		EventID:      mustUUIDv7(t),
		TenantID:     tenantID,
		RunID:        runID,
		RunSeq:       seq,
		EventType:    "run.updated",
		OccurredAtUs: seq * 1000,
		Payload:      []byte(`{"ok":true}`),
	}
}

func TestEventBus_FanOutUnsubAndSlowSubscriber(t *testing.T) {
	t.Parallel()

	t.Run("fanout_tenant_isolation_and_slow_subscriber", func(t *testing.T) {
		t.Parallel()

		bus := eventbus.New(eventbus.Config{BufferSize: 2})
		defer func() { _ = bus.Close() }()

		tenantA := mustTenantID(t)
		tenantB := mustTenantID(t)
		run1 := mustUUIDv7(t)
		run2 := mustUUIDv7(t)

		allSub1, err := bus.SubscribeAll()
		if err != nil {
			t.Fatalf("SubscribeAll 1: %v", err)
		}
		allSub2, err := bus.SubscribeAll()
		if err != nil {
			t.Fatalf("SubscribeAll 2: %v", err)
		}
		runSubA1, err := bus.SubscribeRun(tenantA, run1)
		if err != nil {
			t.Fatalf("SubscribeRun A1: %v", err)
		}
		runSubB1, err := bus.SubscribeRun(tenantB, run1)
		if err != nil {
			t.Fatalf("SubscribeRun B1: %v", err)
		}
		slowRunSub, err := bus.SubscribeRun(tenantA, run1)
		if err != nil {
			t.Fatalf("SubscribeRun slow: %v", err)
		}

		expectEvent := func(name string, sub *eventbus.Subscription, wantTenant identity.TenantID, wantRun identity.BinaryUUID, wantSeq int64) ports.Event {
			t.Helper()
			select {
			case ev, ok := <-sub.Events():
				if !ok {
					t.Fatalf("%s closed unexpectedly", name)
				}
				if ev.TenantID != wantTenant || ev.RunID != wantRun || ev.RunSeq != wantSeq {
					t.Fatalf("%s got (%v, %v, %d), want (%v, %v, %d)", name, ev.TenantID, ev.RunID, ev.RunSeq, wantTenant, wantRun, wantSeq)
				}
				return ev
			default:
				t.Fatalf("%s missing expected event seq=%d", name, wantSeq)
				return ports.Event{}
			}
		}
		expectEmpty := func(name string, sub *eventbus.Subscription) {
			t.Helper()
			select {
			case ev := <-sub.Events():
				t.Fatalf("%s received unexpected event: %+v", name, ev)
			default:
			}
		}

		// Publish 4 events for (tenantA, run1); drain fast subs per publish while slowRunSub never drains.
		for seq := int64(1); seq <= 4; seq++ {
			if err := bus.Publish(makeEvent(t, tenantA, run1, seq)); err != nil {
				t.Fatalf("Publish A/run1 seq=%d: %v", seq, err)
			}
			expectEvent("allSub1", allSub1, tenantA, run1, seq)
			expectEvent("allSub2", allSub2, tenantA, run1, seq)
			expectEvent("runSubA1", runSubA1, tenantA, run1, seq)
			expectEmpty("runSubB1", runSubB1)
		}

		// Publish for (tenantA, run2): only wildcard subs receive it.
		if err := bus.Publish(makeEvent(t, tenantA, run2, 1)); err != nil {
			t.Fatalf("Publish A/run2: %v", err)
		}
		expectEvent("allSub1", allSub1, tenantA, run2, 1)
		expectEvent("allSub2", allSub2, tenantA, run2, 1)
		expectEmpty("runSubA1", runSubA1)
		expectEmpty("runSubB1", runSubB1)

		// Publish for (tenantB, run1): wildcard subs + runSubB1 receive it; runSubA1 isolated by tenant.
		if err := bus.Publish(makeEvent(t, tenantB, run1, 1)); err != nil {
			t.Fatalf("Publish B/run1: %v", err)
		}
		expectEvent("allSub1", allSub1, tenantB, run1, 1)
		expectEvent("allSub2", allSub2, tenantB, run1, 1)
		expectEvent("runSubB1", runSubB1, tenantB, run1, 1)
		expectEmpty("runSubA1", runSubA1)

		// Slow subscriber buffered first 2, dropped remaining 2, and signaled resync.
		if !slowRunSub.ResyncRequired() {
			t.Fatal("expected slowRunSub.ResyncRequired() == true")
		}
		if got := slowRunSub.DroppedCount(); got != 2 {
			t.Fatalf("slowRunSub.DroppedCount() = %d, want 2", got)
		}
		select {
		case <-slowRunSub.Resync():
		default:
			t.Fatal("expected slowRunSub.Resync() channel to receive signal")
		}
		// Subsequent overflow keeps incrementing DroppedCount even when resyncCh was drained or full.
		if err := bus.Publish(makeEvent(t, tenantA, run1, 5)); err != nil {
			t.Fatalf("Publish overflow: %v", err)
		}
		expectEvent("allSub1", allSub1, tenantA, run1, 5)
		expectEvent("allSub2", allSub2, tenantA, run1, 5)
		expectEvent("runSubA1", runSubA1, tenantA, run1, 5)
		if got := slowRunSub.DroppedCount(); got != 3 {
			t.Fatalf("slowRunSub.DroppedCount() = %d, want 3", got)
		}
		select {
		case <-slowRunSub.Resync():
		default:
			t.Fatal("expected second slowRunSub.Resync() signal after draining")
		}

		if got := len(slowRunSub.Events()); got != 2 {
			t.Fatalf("slowRunSub buffered %d events, want 2", got)
		}
		if ev1 := <-slowRunSub.Events(); ev1.RunSeq != 1 {
			t.Fatalf("slowRunSub first buffered seq = %d, want 1", ev1.RunSeq)
		}
		if ev2 := <-slowRunSub.Events(); ev2.RunSeq != 2 {
			t.Fatalf("slowRunSub second buffered seq = %d, want 2", ev2.RunSeq)
		}

		// Unsubscribe idempotency and post-unsub isolation.
		allSub2.Close()
		allSub2.Close()
		if _, ok := <-allSub2.Events(); ok {
			t.Fatal("expected allSub2.Events() to be closed")
		}
		if _, ok := <-allSub2.Resync(); ok {
			t.Fatal("expected allSub2.Resync() to be closed")
		}

		if err := bus.Publish(makeEvent(t, tenantA, run1, 6)); err != nil {
			t.Fatalf("Publish after sub close: %v", err)
		}
		select {
		case ev := <-allSub1.Events():
			if ev.RunSeq != 6 {
				t.Fatalf("allSub1 got seq=%d, want 6", ev.RunSeq)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for allSub1 after allSub2.Close")
		}
	})

	t.Run("invalid_uuids_and_post_close", func(t *testing.T) {
		t.Parallel()

		bus := eventbus.New(eventbus.Config{}) // default buffer size 64
		validTenant := mustTenantID(t)
		validRun := mustUUIDv7(t)
		badUUID := identity.BinaryUUID{1, 2, 3} // invalid version/variant

		if _, err := bus.SubscribeRun(identity.TenantID{}, validRun); !errors.Is(err, ports.ErrInvalidInput) {
			t.Fatalf("zero tenant err = %v, want ports.ErrInvalidInput", err)
		}
		if _, err := bus.SubscribeRun(validTenant, identity.BinaryUUID{}); !errors.Is(err, ports.ErrInvalidInput) {
			t.Fatalf("zero run err = %v, want ports.ErrInvalidInput", err)
		}
		if _, err := bus.SubscribeRun(validTenant, badUUID); !errors.Is(err, ports.ErrInvalidInput) {
			t.Fatalf("bad run uuid err = %v, want ports.ErrInvalidInput", err)
		}

		sub, err := bus.SubscribeRun(validTenant, validRun)
		if err != nil {
			t.Fatalf("SubscribeRun: %v", err)
		}
		for i := int64(1); i <= 64; i++ {
			if err := bus.Publish(makeEvent(t, validTenant, validRun, i)); err != nil {
				t.Fatalf("Publish %d: %v", i, err)
			}
		}
		if sub.DroppedCount() != 0 || sub.ResyncRequired() {
			t.Fatalf("default buffer 64 dropped %d events", sub.DroppedCount())
		}

		if err := bus.Close(); err != nil {
			t.Fatalf("Close 1: %v", err)
		}
		if err := bus.Close(); err != nil {
			t.Fatalf("Close 2: %v", err)
		}
		if _, ok := <-sub.Resync(); ok {
			t.Fatal("expected sub.Resync() closed after Bus.Close")
		}
		drained := 0
		for range sub.Events() {
			drained++
		}
		if drained != 64 {
			t.Fatalf("drained %d buffered events after Bus.Close, want 64", drained)
		}
		sub.Close()

		if _, err := bus.SubscribeAll(); !errors.Is(err, eventbus.ErrBusClosed) {
			t.Fatalf("SubscribeAll after Close = %v, want ErrBusClosed", err)
		}
		if _, err := bus.SubscribeRun(validTenant, validRun); !errors.Is(err, eventbus.ErrBusClosed) {
			t.Fatalf("SubscribeRun after Close = %v, want ErrBusClosed", err)
		}
		if err := bus.Publish(makeEvent(t, validTenant, validRun, 65)); !errors.Is(err, eventbus.ErrBusClosed) {
			t.Fatalf("Publish after Close = %v, want ErrBusClosed", err)
		}
	})

	t.Run("concurrent_subscribe_publish_and_close_race", func(t *testing.T) {
		t.Parallel()

		for round := 0; round < 10; round++ {
			bus := eventbus.New(eventbus.Config{BufferSize: 4})
			tenant := mustTenantID(t)
			runA := mustUUIDv7(t)
			runB := mustUUIDv7(t)
			if runA == runB {
				t.Fatal("runA and runB must be distinct")
			}

			const (
				numSubs  = 4
				subIters = 40
				numPubs  = 4
				pubIters = 50
			)
			// Precompute event IDs on the test goroutine: mustUUIDv7(t) calls
			// t.Fatalf, which is illegal from a non-test goroutine.
			eventIDs := make([]identity.BinaryUUID, numPubs*pubIters)
			for i := range eventIDs {
				eventIDs[i] = mustUUIDv7(t)
			}

			var subsMu sync.Mutex
			var created []*eventbus.Subscription

			var wg sync.WaitGroup
			for w := 0; w < numSubs; w++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					for i := 0; i < subIters; i++ {
						var sub *eventbus.Subscription
						var err error
						if (worker+i)%2 == 0 {
							sub, err = bus.SubscribeAll()
						} else {
							r := runA
							if i%3 == 0 {
								r = runB
							}
							sub, err = bus.SubscribeRun(tenant, r)
						}
						if err != nil {
							if !errors.Is(err, eventbus.ErrBusClosed) {
								t.Errorf("unexpected subscribe err: %v", err)
							}
							return
						}
						subsMu.Lock()
						created = append(created, sub)
						subsMu.Unlock()
						if i%3 == 0 {
							sub.Close()
						}
					}
				}(w)
			}

			for p := 0; p < numPubs; p++ {
				wg.Add(1)
				go func(pub int) {
					defer wg.Done()
					for seq := int64(1); seq <= int64(pubIters); seq++ {
						r := runA
						if (int64(pub)+seq)%2 == 0 {
							r = runB
						}
						idx := pub*pubIters + int(seq-1)
						err := bus.Publish(ports.Event{
							EventID:   eventIDs[idx],
							TenantID:  tenant,
							RunID:     r,
							RunSeq:    seq,
							EventType: "node.updated",
						})
						if err != nil && !errors.Is(err, eventbus.ErrBusClosed) {
							t.Errorf("unexpected publish err: %v", err)
						}
					}
				}(p)
			}

			// Concurrent Bus.Close + Subscription.Close stress to verify zero
			// lock-inversion deadlock. No wall-clock sleep: the goroutines above
			// race naturally with the close gate.
			closeGate := make(chan struct{})
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-closeGate
				if err := bus.Close(); err != nil {
					t.Errorf("bus.Close() err = %v, want nil", err)
				}
			}()
			go func() {
				defer wg.Done()
				<-closeGate
				subsMu.Lock()
				snapshot := append([]*eventbus.Subscription(nil), created...)
				subsMu.Unlock()
				for _, s := range snapshot {
					s.Close()
				}
			}()

			close(closeGate)

			doneCh := make(chan struct{})
			go func() {
				wg.Wait()
				close(doneCh)
			}()
			select {
			case <-doneCh:
			case <-time.After(30 * time.Second):
				t.Fatal("race test did not finish within 30s")
			}
		}
	})

	t.Run("publish_validation_and_buffer_edge_cases", func(t *testing.T) {
		t.Parallel()

		// Publish must fail closed on invalid tenant / run IDs.
		bus := eventbus.New(eventbus.Config{})
		validTenant := mustTenantID(t)
		validRun := mustUUIDv7(t)
		badRun := identity.BinaryUUID{1, 2, 3}

		if err := bus.Publish(ports.Event{
			EventID:  mustUUIDv7(t),
			TenantID: identity.TenantID{},
			RunID:    validRun,
		}); !errors.Is(err, ports.ErrInvalidInput) {
			t.Fatalf("Publish(zero tenant) err = %v, want ports.ErrInvalidInput", err)
		}
		if err := bus.Publish(ports.Event{
			EventID:  mustUUIDv7(t),
			TenantID: validTenant,
			RunID:    identity.BinaryUUID{},
		}); !errors.Is(err, ports.ErrInvalidInput) {
			t.Fatalf("Publish(zero run) err = %v, want ports.ErrInvalidInput", err)
		}
		if err := bus.Publish(ports.Event{
			EventID:  mustUUIDv7(t),
			TenantID: validTenant,
			RunID:    badRun,
		}); !errors.Is(err, ports.ErrInvalidInput) {
			t.Fatalf("Publish(bad run uuid) err = %v, want ports.ErrInvalidInput", err)
		}
		if err := bus.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// BufferSize <= 0 must behave unambiguously: either default to a
		// positive size (no drop on 2 publishes) or treat as zero capacity
		// (drop + resync). Silent swallowing is a failure.
		for _, bufSize := range []int{0, -1} {
			bufSize := bufSize
			t.Run(fmt.Sprintf("BufferSize=%d", bufSize), func(t *testing.T) {
				bus := eventbus.New(eventbus.Config{BufferSize: bufSize})
				defer func() { _ = bus.Close() }()

				tenant := mustTenantID(t)
				run := mustUUIDv7(t)
				sub, err := bus.SubscribeRun(tenant, run)
				if err != nil {
					t.Fatalf("SubscribeRun: %v", err)
				}

				for seq := int64(1); seq <= 2; seq++ {
					if err := bus.Publish(makeEvent(t, tenant, run, seq)); err != nil {
						t.Fatalf("Publish seq=%d: %v", seq, err)
					}
				}

				dropped := sub.DroppedCount()
				if dropped > 0 && !sub.ResyncRequired() {
					t.Fatalf("BufferSize=%d: %d events dropped but ResyncRequired()=false", bufSize, dropped)
				}
				if dropped == 0 && len(sub.Events()) != 2 {
					t.Fatalf("BufferSize=%d: dropped=0 but buffered=%d, want 2", bufSize, len(sub.Events()))
				}
			})
		}
	})

	t.Run("payload_defensive_copy", func(t *testing.T) {
		t.Parallel()

		bus := eventbus.New(eventbus.Config{BufferSize: 8})
		defer func() { _ = bus.Close() }()

		tenant := mustTenantID(t)
		run := mustUUIDv7(t)
		sub, err := bus.SubscribeRun(tenant, run)
		if err != nil {
			t.Fatalf("SubscribeRun: %v", err)
		}

		want := `{"ok":true}`
		payload := []byte(want)
		ev := ports.Event{
			EventID:   mustUUIDv7(t),
			TenantID:  tenant,
			RunID:     run,
			RunSeq:    1,
			EventType: "payload.copy",
			Payload:   payload,
		}
		if err := bus.Publish(ev); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		// Mutate the caller's slice after Publish. If the bus stored a reference
		// rather than a copy, the subscriber would see the mutation.
		payload[0] = 'X'

		select {
		case got := <-sub.Events():
			if string(got.Payload) != want {
				t.Fatalf("payload = %q, want %q (bus did not defensively copy caller slice)", got.Payload, want)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for event")
		}
	})
}
