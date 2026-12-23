package sqlite_test

import (
	"context"
	"errors"
	"testing"

	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestReplayAfter_ExactPurgeAndEmptyRunBoundaries(t *testing.T) {
	_, store := openOutboxTestStore(t)
	ctx := context.Background()

	// Empty run (next_run_seq == 1, 0 emitted events) must return empty slice, never ErrResyncRequired.
	emptyRun := mustUUIDv7(t, 1201)
	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       emptyRun,
		CreatedAtUs: 1_000,
	}); err != nil {
		t.Fatalf("CreateRun empty: %v", err)
	}
	for _, after := range []int64{0, 1, 10} {
		evs, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       emptyRun,
			AfterRunSeq: after,
		})
		if err != nil || evs == nil || len(evs) != 0 {
			t.Fatalf("empty run ReplayAfter(after=%d) = (%#v, %v), want non-nil empty slice", after, evs, err)
		}
	}

	// Run with N=4 events all expired and purged: after 0..N-2 -> ErrResyncRequired; after N-1 -> empty slice.
	purgedRun := mustUUIDv7(t, 1202)
	const baseTs = int64(2_000_000)
	const n = 4
	for i := 1; i <= n; i++ {
		var runMut *ports.RunMutation
		if i == 1 {
			runMut = &ports.RunMutation{Create: true, Status: ports.RunStatusRunning}
		}
		if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:        identity.SoloLocalTenantUUID,
			RunID:           purgedRun,
			EventType:       "ev.boundary",
			Payload:         []byte{byte(i)},
			OccurredAtUs:    baseTs + int64(i),
			ReplayRetention: ports.MinReplayRetention,
			Run:             runMut,
		}); err != nil {
			t.Fatalf("AtomicEmit %d: %v", i, err)
		}
	}

	deleted, err := store.PurgeExpiredReplayBatch(ctx, baseTs+ports.MinReplayRetention.Microseconds()+100, 10)
	if err != nil || deleted != n {
		t.Fatalf("PurgeExpiredReplayBatch = (%d, %v), want (%d, nil)", deleted, err, n)
	}

	// next_run_seq is n+1 (=5), so next_run_seq-2 = 3 and next_run_seq-1 = 4.
	for after := int64(0); after <= n-1; after++ {
		if _, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       purgedRun,
			AfterRunSeq: after,
		}); !errors.Is(err, ports.ErrResyncRequired) {
			t.Fatalf("ReplayAfter(after=%d) after full purge err = %v, want ErrResyncRequired", after, err)
		}
	}
	for _, after := range []int64{n, n + 1} {
		evs, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       purgedRun,
			AfterRunSeq: after,
		})
		if err != nil || evs == nil || len(evs) != 0 {
			t.Fatalf("ReplayAfter(after=%d) after full purge = (%#v, %v), want non-nil empty slice", after, evs, err)
		}
	}
}

func TestAtomicEmit_PayloadImmutabilityAcrossReplayAndOutbox(t *testing.T) {
	_, store := openOutboxTestStore(t)
	ctx := context.Background()

	runID := mustUUIDv7(t, 1301)
	callerPayload := []byte(`{"step":"init"}`)
	callerReplay := []byte(`{"replay":"init"}`)

	res, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID,
		EventType:        "run.init",
		Payload:          callerPayload,
		ServerEventBytes: callerReplay,
		OccurredAtUs:     10_000,
		Run:              &ports.RunMutation{Create: true, Status: ports.RunStatusRunning},
	})
	if err != nil {
		t.Fatalf("AtomicEmit: %v", err)
	}

	// Mutate caller inputs and EmitResult payload after AtomicEmit returns.
	callerPayload[0] = '!'
	callerReplay[0] = '?'
	res.Event.Payload[0] = '#'

	due, err := store.FetchDueOutboxBatch(ctx, 20_000, 10)
	if err != nil || len(due) != 1 {
		t.Fatalf("FetchDueOutboxBatch = (%d, %v), want 1", len(due), err)
	}
	if string(due[0].Event.Payload) != `{"step":"init"}` {
		t.Fatalf("outbox payload corrupted: %q", due[0].Event.Payload)
	}
	due[0].Event.Payload[0] = '@'

	due2, err := store.FetchDueOutboxBatch(ctx, 20_000, 10)
	if err != nil || len(due2) != 1 || string(due2[0].Event.Payload) != `{"step":"init"}` {
		t.Fatalf("outbox payload corrupted by reader mutation: %+v, err=%v", due2, err)
	}

	rep, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		AfterRunSeq: 0,
	})
	if err != nil || len(rep) != 1 {
		t.Fatalf("ReplayAfter = (%d, %v), want 1", len(rep), err)
	}
	if string(rep[0].Payload) != `{"replay":"init"}` {
		t.Fatalf("replay payload corrupted: %q", rep[0].Payload)
	}
	rep[0].Payload[0] = '$'

	rep2, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		AfterRunSeq: 0,
	})
	if err != nil || len(rep2) != 1 || string(rep2[0].Payload) != `{"replay":"init"}` {
		t.Fatalf("replay payload corrupted by reader mutation: %+v, err=%v", rep2, err)
	}
}

func TestAtomicEmit_ServerEventBytesEdgeCases(t *testing.T) {
	t.Run("nil_ServerEventBytes_falls_back_to_Payload_in_replay", func(t *testing.T) {
		_, store := openOutboxTestStore(t)
		ctx := context.Background()

		runID := mustUUIDv7(t, 1401)
		if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:         identity.SoloLocalTenantUUID,
			RunID:            runID,
			EventType:        "ev.nil-replay",
			Payload:          []byte(`{"p":1}`),
			ServerEventBytes: nil,
			OccurredAtUs:     10_000,
			Run:              &ports.RunMutation{Create: true, Status: ports.RunStatusRunning},
		}); err != nil {
			t.Fatalf("AtomicEmit: %v", err)
		}

		// Outbox payload preserved.
		due, err := store.FetchDueOutboxBatch(ctx, 20_000, 10)
		if err != nil || len(due) != 1 {
			t.Fatalf("FetchDueOutboxBatch = (%d, %v), want 1", len(due), err)
		}
		if string(due[0].Event.Payload) != `{"p":1}` {
			t.Fatalf("outbox payload = %q, want {\"p\":1}", due[0].Event.Payload)
		}

		// Contract: nil ServerEventBytes falls back to a defensive copy of
		// Payload for the replay row (outbox_store.go: serverEventSrc = payloadCopy).
		rep, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			AfterRunSeq: 0,
		})
		if err != nil || len(rep) != 1 {
			t.Fatalf("ReplayAfter = (%d, %v), want 1", len(rep), err)
		}
		if string(rep[0].Payload) != `{"p":1}` {
			t.Fatalf("replay payload = %q, want {\"p\":1} (fallback to Payload)", rep[0].Payload)
		}
	})

	t.Run("empty_ServerEventBytes_distinct_from_nil", func(t *testing.T) {
		_, store := openOutboxTestStore(t)
		ctx := context.Background()

		runID := mustUUIDv7(t, 1402)
		if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:         identity.SoloLocalTenantUUID,
			RunID:            runID,
			EventType:        "ev.empty-replay",
			Payload:          []byte(`{"p":2}`),
			ServerEventBytes: []byte{}, // non-nil but zero length
			OccurredAtUs:     10_000,
			Run:              &ports.RunMutation{Create: true, Status: ports.RunStatusRunning},
		}); err != nil {
			t.Fatalf("AtomicEmit: %v", err)
		}

		// Contract: non-nil empty ServerEventBytes is NOT nil, so the fallback
		// does not kick in; replay stores the empty slice as-is.
		rep, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			AfterRunSeq: 0,
		})
		if err != nil || len(rep) != 1 {
			t.Fatalf("ReplayAfter = (%d, %v), want 1", len(rep), err)
		}
		if len(rep[0].Payload) != 0 {
			t.Fatalf("replay payload = %q (len %d), want empty (ServerEventBytes was []byte{}, not nil)",
				rep[0].Payload, len(rep[0].Payload))
		}
	})

	t.Run("nil_Payload_with_populated_ServerEventBytes", func(t *testing.T) {
		_, store := openOutboxTestStore(t)
		ctx := context.Background()

		runID := mustUUIDv7(t, 1403)
		if _, err := store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:         identity.SoloLocalTenantUUID,
			RunID:            runID,
			EventType:        "ev.nil-outbox",
			Payload:          nil,
			ServerEventBytes: []byte(`{"replay":"only"}`),
			OccurredAtUs:     10_000,
			Run:              &ports.RunMutation{Create: true, Status: ports.RunStatusRunning},
		}); err != nil {
			t.Fatalf("AtomicEmit: %v", err)
		}

		// Outbox: empty/nil Payload (ServerEventBytes must not leak into outbox).
		due, err := store.FetchDueOutboxBatch(ctx, 20_000, 10)
		if err != nil || len(due) != 1 {
			t.Fatalf("FetchDueOutboxBatch = (%d, %v), want 1", len(due), err)
		}
		if len(due[0].Event.Payload) != 0 {
			t.Fatalf("outbox payload = %q, want empty (Payload was nil)", due[0].Event.Payload)
		}

		// Replay: ServerEventBytes preserved.
		rep, err := store.ReplayAfter(ctx, ports.ReplayAfterParams{
			TenantID:    identity.SoloLocalTenantUUID,
			RunID:       runID,
			AfterRunSeq: 0,
		})
		if err != nil || len(rep) != 1 {
			t.Fatalf("ReplayAfter = (%d, %v), want 1", len(rep), err)
		}
		if string(rep[0].Payload) != `{"replay":"only"}` {
			t.Fatalf("replay payload = %q, want {\"replay\":\"only\"}", rep[0].Payload)
		}
	})
}
