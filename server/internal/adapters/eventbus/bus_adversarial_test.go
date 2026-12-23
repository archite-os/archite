package eventbus_test

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/archite-os/archite/server/internal/adapters/eventbus"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestEventBus_ClosePublishSubscribeHammer(t *testing.T) {
	t.Parallel()

	tenant := mustTenantID(t)
	runA := mustUUIDv7(t)
	runB := mustUUIDv7(t)
	if runA == runB {
		t.Fatal("runA and runB must be distinct")
	}

	// Precompute every UUID that will be used inside goroutines. mustUUIDv7(t)
	// calls t.Fatalf on failure, which is illegal from a non-test goroutine.
	const (
		numSubs     = 6
		subIters    = 30
		numPubs     = 6
		pubIters    = 60
		eventIDPool = numPubs * pubIters
	)
	eventIDs := make([]identity.BinaryUUID, eventIDPool)
	for i := range eventIDs {
		eventIDs[i] = mustUUIDv7(t)
	}

	// Helper: runs wg.Wait() with a timeout so a hung goroutine surfaces as a
	// clear failure rather than a 10-minute `go test` timeout.
	waitWithTimeout := func(t *testing.T, wg *sync.WaitGroup, d time.Duration) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(d):
			t.Fatalf("hammer did not finish within %v (hung drain goroutine?)", d)
		}
	}

	for _, bufferSize := range []int{0, 1, 2} {
		bufferSize := bufferSize
		t.Run(fmt.Sprintf("BufferSize=%d", bufferSize), func(t *testing.T) {
			for round := 0; round < 15; round++ {
				bus := eventbus.New(eventbus.Config{BufferSize: bufferSize})
				var wg sync.WaitGroup
				var seqGen atomic.Int64
				startGate := make(chan struct{})

				for w := 0; w < numSubs; w++ {
					wg.Add(1)
					go func(id int) {
						defer wg.Done()
						<-startGate
						for i := 0; i < subIters; i++ {
							var sub *eventbus.Subscription
							var err error
							if (id+i)%2 == 0 {
								sub, err = bus.SubscribeAll()
							} else {
								r := runA
								if i%2 == 0 {
									r = runB
								}
								sub, err = bus.SubscribeRun(tenant, r)
							}
							if err != nil {
								if !errors.Is(err, eventbus.ErrBusClosed) {
									t.Errorf("Subscribe err = %v, want ErrBusClosed", err)
								}
								return
							}

							// Drain concurrently and race Subscription.Close against Bus.Close and Publish.
							drainedDone := make(chan struct{})
							go func(s *eventbus.Subscription) {
								defer close(drainedDone)
								for {
									select {
									case ev, ok := <-s.Events():
										if !ok {
											return
										}
										if len(ev.Payload) > 0 && ev.Payload[0] != '{' {
											t.Errorf("unexpected payload byte %q", ev.Payload[0])
										}
									case _, ok := <-s.Resync():
										if !ok {
											return
										}
									}
								}
							}(sub)

							if i%2 == 0 {
								sub.Close()
								sub.Close()
							}
							if i == 15 {
								if err := bus.Close(); err != nil {
									t.Errorf("bus.Close() err = %v, want nil (Close must be idempotent)", err)
								}
							}
							if i%2 != 0 {
								sub.Close()
							}
							<-drainedDone
						}
					}(w)
				}

				for p := 0; p < numPubs; p++ {
					wg.Add(1)
					go func(pub int) {
						defer wg.Done()
						<-startGate
						for i := 0; i < pubIters; i++ {
							seq := seqGen.Add(1)
							idx := pub*pubIters + i
							r := runA
							if (pub+i)%2 == 0 {
								r = runB
							}
							err := bus.Publish(ports.Event{
								EventID:   eventIDs[idx],
								TenantID:  tenant,
								RunID:     r,
								RunSeq:    seq,
								EventType: "hammer.ev",
								Payload:   []byte(`{"ok":true}`),
							})
							if err != nil && !errors.Is(err, eventbus.ErrBusClosed) {
								t.Errorf("Publish err = %v, want ErrBusClosed", err)
							}
						}
					}(p)
				}

				wg.Add(1)
				go func() {
					defer wg.Done()
					<-startGate
					if err := bus.Close(); err != nil {
						t.Errorf("bus.Close() err = %v, want nil", err)
					}
					if err := bus.Close(); err != nil {
						t.Errorf("second bus.Close() err = %v, want nil (must be idempotent)", err)
					}
				}()

				close(startGate)
				waitWithTimeout(t, &wg, 30*time.Second)
			}
		})
	}
}
