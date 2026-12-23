package grpcserver

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestSessionStream_RecvControlPathNeverDeadlocksWhenSendStalls(t *testing.T) {
	_, store, _, srv := newDirectServiceServer(t, 64)
	principal := soloPrincipalForTest(t)
	ctx := identity.WithPrincipal(t.Context(), principal)

	startResp, err := srv.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "challenger-stall-seed",
		ScopeId:        "repo/challenger",
		Objective:      "seed active sub",
	})
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	runID, err := identity.ParseBinaryUUID(startResp.GetRunId())
	if err != nil {
		t.Fatalf("ParseBinaryUUID: %v", err)
	}

	streamCtx := t.Context()
	ms := newMockSessionStream(streamCtx, principal)
	var enableStall atomic.Bool
	var stallOnce sync.Once
	stallEntered := make(chan struct{})
	stallRelease := make(chan struct{})
	ms.sendFn = func(*architev1.ServerEvent) error {
		if enableStall.Load() {
			stallOnce.Do(func() { close(stallEntered) })
			select {
			case <-stallRelease:
			case <-streamCtx.Done():
				return streamCtx.Err()
			}
		}
		return nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.SessionStream(ms)
	}()

	ms.pushClient(&architev1.ClientEvent{
		Event: &architev1.ClientEvent_SubscribeRun{
			SubscribeRun: &architev1.SubscribeRunRequest{
				RunId:       runID.String(),
				AfterRunSeq: 1,
			},
		},
	})
	cu := ms.recvServer(t, 2*time.Second)
	if cu.GetReplayCaughtUp() == nil {
		t.Fatalf("expected ReplayCaughtUp, got %+v", cu)
	}

	enableStall.Store(true)
	// First invalid control event stalls writer inside stream.Send while outCh fills to capacity.
	ms.pushClient(&architev1.ClientEvent{})
	select {
	case <-stallEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for writer to stall in stream.Send")
	}

	// Exceed outCh (128) + recvCh (32) and follow with submit_prompt + valid UnsubscribeRun.
	// If Recv() blocks on outCh or ReplayAfter, push stalls once recvCh fills.
	abortPush := make(chan struct{})
	pushSafe := func(ev *architev1.ClientEvent) bool {
		select {
		case <-abortPush:
			return false
		case ms.recvCh <- ev:
			return true
		}
	}
	pushDone := make(chan struct{})
	go func() {
		defer close(pushDone)
		for i := 0; i < defaultStreamOutBuffer+16; i++ {
			if !pushSafe(&architev1.ClientEvent{}) {
				return
			}
		}
		if !pushSafe(&architev1.ClientEvent{
			Event: &architev1.ClientEvent_SubmitPrompt{
				SubmitPrompt: &architev1.StartRunRequest{
					IdempotencyKey: "challenger-after-stall",
					ScopeId:        "repo/challenger-after-stall",
					Objective:      "must not block Recv",
				},
			},
		}) {
			return
		}
		for i := 0; i < 48; i++ {
			if !pushSafe(&architev1.ClientEvent{
				Event: &architev1.ClientEvent_UnsubscribeRun{
					UnsubscribeRun: &architev1.UnsubscribeRunRequest{RunId: "bad-uuid"},
				},
			}) {
				return
			}
		}
		pushSafe(&architev1.ClientEvent{
			Event: &architev1.ClientEvent_UnsubscribeRun{
				UnsubscribeRun: &architev1.UnsubscribeRunRequest{RunId: runID.String()},
			},
		})
	}()

	select {
	case <-pushDone:
	case <-time.After(3 * time.Second):
		close(abortPush)
		close(stallRelease)
		<-pushDone
		ms.closeClient()
		if sErr := <-errCh; sErr != nil {
			t.Errorf("SessionStream exit err = %v", sErr)
		}
		t.Fatal("SessionStream Recv() deadlocked on outCh while stream.Send was stalled")
	}

	close(stallRelease)
	ms.closeClient()
	select {
	case sErr := <-errCh:
		if sErr != nil {
			t.Fatalf("SessionStream exit err = %v, want nil", sErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for SessionStream clean exit")
	}
	if ms.raceErr.Load() {
		t.Fatal("concurrent stream.Send detected")
	}

	page, err := store.ListRunsSummary(ctx, ports.ListRunsSummaryFilter{
		TenantID: identity.SoloLocalTenantUUID,
		ScopeID:  "repo/challenger-after-stall",
		Limit:    10,
	})
	if err != nil {
		t.Fatalf("ListRunsSummary: %v", err)
	}
	if len(page.Runs) != 1 {
		t.Fatalf("submit_prompt runs = %d, want 1", len(page.Runs))
	}
}
