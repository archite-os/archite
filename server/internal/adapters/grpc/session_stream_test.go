package grpcserver

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/adapters/eventbus"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/sqlcgen"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type mockSessionStream struct {
	grpc.ServerStream
	ctx      context.Context
	recvCh   chan *architev1.ClientEvent
	recvMu   sync.Mutex
	closed   bool
	sendFn   func(*architev1.ServerEvent) error
	sentMu   sync.Mutex
	sent     []*architev1.ServerEvent
	sentCh   chan *architev1.ServerEvent
	inSend   atomic.Int32
	raceErr  atomic.Bool
}

func newMockSessionStream(ctx context.Context, principal identity.Principal) *mockSessionStream {
	return &mockSessionStream{
		ctx:    identity.WithPrincipal(ctx, principal),
		recvCh: make(chan *architev1.ClientEvent, 32),
		sentCh: make(chan *architev1.ServerEvent, 512),
	}
}

func (m *mockSessionStream) Context() context.Context {
	return m.ctx
}

func (m *mockSessionStream) SetHeader(metadata.MD) error  { return nil }
func (m *mockSessionStream) SendHeader(metadata.MD) error { return nil }
func (m *mockSessionStream) SetTrailer(metadata.MD)       {}
func (m *mockSessionStream) SendMsg(any) error            { return nil }
func (m *mockSessionStream) RecvMsg(any) error            { return nil }

func (m *mockSessionStream) Send(ev *architev1.ServerEvent) error {
	if m.inSend.Add(1) != 1 {
		m.raceErr.Store(true)
	}
	defer m.inSend.Add(-1)

	if m.sendFn != nil {
		if err := m.sendFn(ev); err != nil {
			return err
		}
	}
	m.sentMu.Lock()
	m.sent = append(m.sent, ev)
	m.sentMu.Unlock()
	select {
	case m.sentCh <- ev:
	default:
	}
	return nil
}

func (m *mockSessionStream) Recv() (*architev1.ClientEvent, error) {
	select {
	case <-m.ctx.Done():
		return nil, m.ctx.Err()
	case ev, ok := <-m.recvCh:
		if !ok {
			return nil, io.EOF
		}
		return ev, nil
	}
}

func (m *mockSessionStream) pushClient(ev *architev1.ClientEvent) {
	select {
	case m.recvCh <- ev:
	case <-m.ctx.Done():
	}
}

func (m *mockSessionStream) closeClient() {
	m.recvMu.Lock()
	if !m.closed {
		m.closed = true
		close(m.recvCh)
	}
	m.recvMu.Unlock()
}

func (m *mockSessionStream) recvServer(t *testing.T, timeout time.Duration) *architev1.ServerEvent {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case ev := <-m.sentCh:
		return ev
	case <-timer.C:
		t.Fatalf("timed out waiting for ServerEvent")
		return nil
	}
}

func newDirectServiceServer(t *testing.T, busBuf int) (*sqlite.DB, *sqlite.ControlPlaneStore, *eventbus.Bus, *architeuthisServer) {
	t.Helper()
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "core.db")
	db, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close: %v", err)
		}
	})
	if err := migrations.Migrate(ctx, db); err != nil {
		t.Fatalf("migrations.Migrate: %v", err)
	}
	if err := migrations.SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("migrations.SeedSystemTenants: %v", err)
	}
	store := sqlite.NewControlPlaneStore(db)
	bus := eventbus.New(eventbus.Config{BufferSize: busBuf})
	t.Cleanup(func() { _ = bus.Close() })

	nowFn := func() time.Time { return time.UnixMicro(1_700_000_000_000_000).UTC() }
	srv := &architeuthisServer{
		idempExec:        NewIdempotencyExecutor(store, nowFn),
		runStore:         store,
		snapshotStore:    store,
		eventBus:         bus,
		replayRetention:  ports.MinReplayRetention,
		maxOutboxPending: 1024,
		now:              nowFn,
	}
	return db, store, bus, srv
}

func soloPrincipalForTest(t *testing.T) identity.Principal {
	t.Helper()
	op, err := identity.DeriveSoloOperatorID("1000")
	if err != nil {
		t.Fatalf("DeriveSoloOperatorID: %v", err)
	}
	return identity.Principal{
		TenantID:   identity.SoloLocalTenantUUID,
		OperatorID: op,
	}
}

func marshalNodeStateEvent(t *testing.T, runID identity.BinaryUUID, seq int64, nodeID identity.BinaryUUID) []byte {
	t.Helper()
	ev := &architev1.ServerEvent{
		RunId:  runID.String(),
		RunSeq: seq,
		Event: &architev1.ServerEvent_NodeState{
			NodeState: &architev1.NodeStateChangedEvent{
				NodeId: nodeID.String(),
				State:  architev1.NodeState_NODE_STATE_RUNNING,
			},
		},
	}
	raw, err := proto.Marshal(ev)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	return raw
}

func TestSessionStream_ConcurrentSendSafetyValidationResubscribeAndSendErr(t *testing.T) {
	_, store, bus, srv := newDirectServiceServer(t, 128)
	principal := soloPrincipalForTest(t)
	ctx := identity.WithPrincipal(t.Context(), principal)

	// Create 6 runs for concurrent fan-in onto one SessionStream.
	const numRuns = 6
	runIDs := make([]identity.BinaryUUID, numRuns)
	for i := 0; i < numRuns; i++ {
		resp, err := srv.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: "conc-run-" + string(rune('a'+i)),
			ScopeId:        "repo/conc",
			Objective:      "concurrent send safety",
		})
		if err != nil {
			t.Fatalf("StartRun[%d]: %v", i, err)
		}
		rid, err := identity.ParseBinaryUUID(resp.GetRunId())
		if err != nil {
			t.Fatalf("ParseBinaryUUID: %v", err)
		}
		runIDs[i] = rid
	}

	// Also create a foreign-tenant run to verify tenant isolation in SubscribeRun.
	foreignRunID := mustTestUUIDv7(t, 901)
	if _, err := store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:         identity.PlatformTenantUUID,
		RunID:            foreignRunID,
		ScopeID:          "repo/foreign",
		Objective:        "foreign",
		EffectiveTier:    ports.ExecutionTierStandard,
		OccurredAtUs:     1_700_000_000_000_000,
		ServerEventBytes: []byte("foreign"),
	}); err != nil {
		t.Fatalf("CreateRunSummary foreign: %v", err)
	}

	streamCtx, cancelStream := context.WithCancel(t.Context())
	defer cancelStream()
	ms := newMockSessionStream(streamCtx, principal)
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.SessionStream(ms)
	}()

	// 1. Nil ClientEvent.Event, nil SubscribeRun, invalid run_id, negative after_run_seq, NotFound/foreign.
	ms.pushClient(&architev1.ClientEvent{})
	ev := ms.recvServer(t, 2*time.Second)
	if status.Code(status.FromProto(ev.GetSubscriptionError().GetStatus()).Err()) != codes.InvalidArgument {
		t.Fatalf("nil event status = %+v, want InvalidArgument", ev.GetSubscriptionError())
	}

	ms.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_SubscribeRun{SubscribeRun: nil}})
	ev = ms.recvServer(t, 2*time.Second)
	if status.Code(status.FromProto(ev.GetSubscriptionError().GetStatus()).Err()) != codes.InvalidArgument {
		t.Fatalf("nil subscribe_run status = %+v, want InvalidArgument", ev.GetSubscriptionError())
	}

	ms.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_SubscribeRun{
		SubscribeRun: &architev1.SubscribeRunRequest{RunId: "bad-uuid", AfterRunSeq: 0},
	}})
	ev = ms.recvServer(t, 2*time.Second)
	if status.Code(status.FromProto(ev.GetSubscriptionError().GetStatus()).Err()) != codes.InvalidArgument {
		t.Fatalf("bad run_id status = %+v, want InvalidArgument", ev.GetSubscriptionError())
	}

	ms.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_SubscribeRun{
		SubscribeRun: &architev1.SubscribeRunRequest{RunId: runIDs[0].String(), AfterRunSeq: -1},
	}})
	ev = ms.recvServer(t, 2*time.Second)
	if status.Code(status.FromProto(ev.GetSubscriptionError().GetStatus()).Err()) != codes.InvalidArgument {
		t.Fatalf("negative after_run_seq status = %+v, want InvalidArgument", ev.GetSubscriptionError())
	}

	ms.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_SubscribeRun{
		SubscribeRun: &architev1.SubscribeRunRequest{RunId: foreignRunID.String(), AfterRunSeq: 0},
	}})
	ev = ms.recvServer(t, 2*time.Second)
	if status.Code(status.FromProto(ev.GetSubscriptionError().GetStatus()).Err()) != codes.NotFound {
		t.Fatalf("foreign run status = %+v, want NotFound", ev.GetSubscriptionError())
	}

	ms.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_UnsubscribeRun{
		UnsubscribeRun: &architev1.UnsubscribeRunRequest{RunId: "bad-uuid"},
	}})
	ev = ms.recvServer(t, 2*time.Second)
	if status.Code(status.FromProto(ev.GetSubscriptionError().GetStatus()).Err()) != codes.InvalidArgument {
		t.Fatalf("bad unsub run_id status = %+v, want InvalidArgument", ev.GetSubscriptionError())
	}

	// 2. Subscribe to all 6 runs (and re-subscribe run 0 to test clean replacement).
	for _, rid := range runIDs {
		ms.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_SubscribeRun{
			SubscribeRun: &architev1.SubscribeRunRequest{RunId: rid.String(), AfterRunSeq: 0},
		}})
	}
	// Expect 6x (seq=1 + replay_caught_up=1) = 12 events.
	// Expect 6x (seq=1 + replay_caught_up=1) = 12 events, one pair per run.
	type runProgress struct {
		sawSeq1   bool
		sawCaught bool
	}
	progress := make(map[string]*runProgress)
	for i := 0; i < numRuns*2; i++ {
		ev := ms.recvServer(t, 2*time.Second)
		rid := ev.GetRunId()
		if rid == "" {
			t.Fatalf("initial event[%d] missing run_id: %+v", i, ev)
		}
		p := progress[rid]
		if p == nil {
			p = &runProgress{}
			progress[rid] = p
		}
		if ev.GetReplayCaughtUp() != nil {
			if ev.GetReplayCaughtUp().GetThroughRunSeq() != 1 {
				t.Fatalf("initial caught_up for %s through_seq = %d, want 1", rid, ev.GetReplayCaughtUp().GetThroughRunSeq())
			}
			if p.sawCaught {
				t.Fatalf("duplicate caught_up for %s", rid)
			}
			p.sawCaught = true
			continue
		}
		if ev.GetRunSeq() != 1 {
			t.Fatalf("initial event for %s seq = %d, want 1", rid, ev.GetRunSeq())
		}
		if p.sawSeq1 {
			t.Fatalf("duplicate seq=1 for %s", rid)
		}
		p.sawSeq1 = true
	}
	if len(progress) != numRuns {
		t.Fatalf("initial events covered %d distinct runs, want %d", len(progress), numRuns)
	}
	for rid, p := range progress {
		if !p.sawSeq1 || !p.sawCaught {
			t.Fatalf("run %s incomplete initial events: seq1=%v caught=%v", rid, p.sawSeq1, p.sawCaught)
		}
	}

	// Re-subscribe runIDs[0] with AfterRunSeq=1 (replaces previous sub cleanly).
	ms.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_SubscribeRun{
		SubscribeRun: &architev1.SubscribeRunRequest{RunId: runIDs[0].String(), AfterRunSeq: 1},
	}})
	ev = ms.recvServer(t, 2*time.Second)
	if ev.GetReplayCaughtUp() == nil || ev.GetReplayCaughtUp().GetThroughRunSeq() != 1 {
		t.Fatalf("resubscribe caught_up = %+v, want through=1", ev)
	}

	// 3. Concurrently publish 25 events across all 6 runs to verify serialized stream.Send under -race.
	var pubWG sync.WaitGroup
	const perRun = 25
	for rIdx, rid := range runIDs {
		pubWG.Add(1)
		go func(idx int, runID identity.BinaryUUID) {
			defer pubWG.Done()
			nid := mustTestUUIDv7(t, int64(100+idx))
			for seq := int64(2); seq <= 1+perRun; seq++ {
				if err := bus.Publish(ports.Event{
					EventID:      mustTestUUIDv7(t, int64(1000*idx)+seq),
					TenantID:     identity.SoloLocalTenantUUID,
					RunID:        runID,
					RunSeq:       seq,
					EventType:    "node.state_changed",
					OccurredAtUs: 1_700_000_000_000_000 + seq,
					Payload:      marshalNodeStateEvent(t, runID, seq, nid),
				}); err != nil {
					t.Errorf("bus.Publish: %v", err)
				}
			}
		}(rIdx, rid)
	}
	pubWG.Wait()

	// Verify exactly 25 live events per run (re-subscribe must have REPLACED,
	// not added — double-delivery would give 50 for runIDs[0]).
	perRunSeqs := make(map[string][]int64)
	for i := 0; i < numRuns*perRun; i++ {
		ev := ms.recvServer(t, 5*time.Second)
		perRunSeqs[ev.GetRunId()] = append(perRunSeqs[ev.GetRunId()], ev.GetRunSeq())
	}
	for _, rid := range runIDs {
		got := perRunSeqs[rid.String()]
		if len(got) != perRun {
			t.Fatalf("run %s received %d live events, want %d (re-subscribe did not replace)", rid, len(got), perRun)
		}
		sorted := append([]int64(nil), got...)
		slices.Sort(sorted)
		for i, seq := range sorted {
			want := int64(i + 2)
			if seq != want {
				t.Fatalf("run %s live seq[%d] = %d, want %d", rid, i, seq, want)
			}
		}
	}
	if ms.raceErr.Load() {
		t.Fatalf("concurrent stream.Send detected!")
	}

	// 4. Clean io.EOF teardown exits with nil error and zero leaked goroutines.
	ms.closeClient()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("SessionStream io.EOF err = %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for SessionStream io.EOF exit")
	}

	// 5. stream.Send error cancels streamCtx cleanly and returns the Send error.
	// Use a `sendCalled` signal so we don't rely on a fixed sleep — the error
	// only appears after Send actually runs.
	wantSendErr := errors.New("broken pipe")
	streamCtx2, cancelStream2 := context.WithCancel(t.Context())
	defer cancelStream2()
	ms2 := newMockSessionStream(streamCtx2, principal)
	sendCalled := make(chan struct{})
	var sendOnce sync.Once
	ms2.sendFn = func(*architev1.ServerEvent) error {
		sendOnce.Do(func() { close(sendCalled) })
		return wantSendErr
	}
	errCh2 := make(chan error, 1)
	go func() {
		errCh2 <- srv.SessionStream(ms2)
	}()
	ms2.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_SubscribeRun{
		SubscribeRun: &architev1.SubscribeRunRequest{RunId: runIDs[0].String(), AfterRunSeq: 0},
	}})

	select {
	case <-sendCalled:
	case <-time.After(2 * time.Second):
		cancelStream2()
		t.Fatal("stream.Send was never called before cancel")
	}
	cancelStream2()
	select {
	case err := <-errCh2:
		if !errors.Is(err, wantSendErr) {
			t.Fatalf("SessionStream Send error = %v, want %v", err, wantSendErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for SessionStream Send error exit")
	}
}

func TestSessionStream_ReplayBatchPaginationAndZeroEventRunBounds(t *testing.T) {
	db, store, bus, srv := newDirectServiceServer(t, 64)
	principal := soloPrincipalForTest(t)
	ctx := identity.WithPrincipal(t.Context(), principal)

	// 1. Legacy run with next_run_seq=1 (0 emitted events): after_run_seq=1 -> RESUME_OUT_OF_WINDOW omitting newest_seq.
	zeroRunID := mustTestUUIDv7(t, 50)
	if _, err := store.CreateRun(ctx, ports.CreateRunParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       zeroRunID,
		Status:      ports.RunStatusPending,
		NextRunSeq:  1,
		CreatedAtUs: 1_700_000_000_000_000,
	}); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	// 2. Run with 520 events (> MaxReplayLimit=500) to exercise multi-batch replay loop.
	startResp, err := srv.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "big-replay",
		ScopeId:        "repo/big",
		Objective:      "multi batch replay",
	})
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	bigRunID, err := identity.ParseBinaryUUID(startResp.GetRunId())
	if err != nil {
		t.Fatalf("ParseBinaryUUID: %v", err)
	}
	nodeID := mustTestUUIDv7(t, 51)
	if err := db.WithWriteTx(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		q := sqlcgen.New(tx)
		for seq := int64(2); seq <= 520; seq++ {
			ts := 1_700_000_000_000_000 + seq
			raw := marshalNodeStateEvent(t, bigRunID, seq, nodeID)
			if err := q.InsertReplayEvent(txCtx, sqlcgen.InsertReplayEventParams{
				TenantID:         identity.SoloLocalTenantUUID,
				RunID:            bigRunID,
				RunSeq:           seq,
				EventID:          mustTestUUIDv7(t, 1000+seq),
				EventType:        "node.state_changed",
				ServerEventBytes: raw,
				RecordedAtUs:     ts,
				RetainUntilUs:    ts + ports.MinReplayRetention.Microseconds(),
			}); err != nil {
				return err
			}
		}
		tidBytes := identity.SoloLocalTenantUUID.Bytes()
		_, err := tx.ExecContext(txCtx, "UPDATE runs SET next_run_seq = 521 WHERE tenant_id = ? AND run_id = ?", tidBytes[:], bigRunID[:])
		return err
	}); err != nil {
		t.Fatalf("seed 520 replay events: %v", err)
	}

	streamCtx, cancelStream := context.WithCancel(t.Context())
	defer cancelStream()
	ms := newMockSessionStream(streamCtx, principal)
	ms.sentCh = make(chan *architev1.ServerEvent, 600)
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.SessionStream(ms)
	}()

	// Zero-event run with after_run_seq=1 -> ERROR_CODE_RESUME_OUT_OF_WINDOW with oldest_seq=1, no newest_seq.
	ms.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_SubscribeRun{
		SubscribeRun: &architev1.SubscribeRunRequest{RunId: zeroRunID.String(), AfterRunSeq: 1},
	}})
	errEv := ms.recvServer(t, 2*time.Second)
	info, infoErr := architeerr.FromStatusProto(errEv.GetSubscriptionError().GetStatus())
	if infoErr != nil || info.Reason != architeerr.ReasonResumeOutOfWindow || info.Metadata[architeerr.MetadataOldestSeq] != "1" {
		t.Fatalf("zero-event out-of-window = (%+v, %v)", info, infoErr)
	}
	if _, hasNewest := info.Metadata[architeerr.MetadataNewestSeq]; hasNewest {
		t.Fatalf("expected newest_seq omitted when next_run_seq<=1, got %+v", info.Metadata)
	}

	// Big replay run: subscribe from 0 -> 520 replayed events + replay_caught_up(520), then live 521.
	ms.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_SubscribeRun{
		SubscribeRun: &architev1.SubscribeRunRequest{RunId: bigRunID.String(), AfterRunSeq: 0},
	}})
	for seq := int64(1); seq <= 520; seq++ {
		ev := ms.recvServer(t, 5*time.Second)
		if ev.GetRunSeq() != seq || ev.GetEventId() == "" || ev.GetRunId() != bigRunID.String() {
			t.Fatalf("replay[%d] = %+v", seq, ev)
		}
	}
	caughtUp := ms.recvServer(t, 2*time.Second)
	if caughtUp.GetReplayCaughtUp() == nil || caughtUp.GetReplayCaughtUp().GetThroughRunSeq() != 520 {
		t.Fatalf("caughtUp = %+v, want through=520", caughtUp)
	}

	// Duplicate seq=520 on live bus is dropped; seq=521 is forwarded.
	for _, seq := range []int64{520, 521} {
		if err := bus.Publish(ports.Event{
			EventID:      mustTestUUIDv7(t, 2000+seq),
			TenantID:     identity.SoloLocalTenantUUID,
			RunID:        bigRunID,
			RunSeq:       seq,
			EventType:    "node.state_changed",
			OccurredAtUs: 1_700_000_000_000_000 + seq,
			Payload:      marshalNodeStateEvent(t, bigRunID, seq, nodeID),
		}); err != nil {
			t.Fatalf("Publish(%d): %v", seq, err)
		}
	}
	liveEv := ms.recvServer(t, 2*time.Second)
	if liveEv.GetRunSeq() != 521 {
		t.Fatalf("liveEv seq = %d, want 521 (520 must be deduped)", liveEv.GetRunSeq())
	}

	cancelStream()
	if err := <-errCh; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("SessionStream cancel err = %v", err)
	}
	ms.sentMu.Lock()
	sentLen := len(ms.sent)
	ms.sentMu.Unlock()
	if sentLen < 522 {
		t.Fatalf("sent accumulator grew to %d, expected >= 522 (520 replay + caught_up + live)", sentLen)
	}
}

func TestSessionStream_SlowSubscriberIsolationAndUnsubscribeUnderStall(t *testing.T) {
	_, _, bus, srv := newDirectServiceServer(t, 2)
	principal := soloPrincipalForTest(t)
	ctx := identity.WithPrincipal(t.Context(), principal)

	r1Resp, err := srv.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "slow-1",
		ScopeId:        "repo/slow",
		Objective:      "slow isolation",
	})
	if err != nil {
		t.Fatalf("StartRun r1: %v", err)
	}
	run1, _ := identity.ParseBinaryUUID(r1Resp.GetRunId())

	r2Resp, err := srv.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "slow-2",
		ScopeId:        "repo/slow",
		Objective:      "other run",
	})
	if err != nil {
		t.Fatalf("StartRun r2: %v", err)
	}
	run2, _ := identity.ParseBinaryUUID(r2Resp.GetRunId())

	// Slow stream stalls inside Send after delivering replay_caught_up for both runs.
	// Unbuffered recvCh proves Recv() actually consumes and completes each message without blocking.
	slowCtx, cancelSlow := context.WithCancel(t.Context())
	defer cancelSlow()
	msSlow := newMockSessionStream(slowCtx, principal)
	msSlow.recvCh = make(chan *architev1.ClientEvent)
	stallEntered := make(chan struct{})
	stallRelease := make(chan struct{})
	var stallOnce sync.Once
	var enableStall atomic.Bool
	msSlow.sendFn = func(ev *architev1.ServerEvent) error {
		if enableStall.Load() {
			stallOnce.Do(func() { close(stallEntered) })
			select {
			case <-stallRelease:
			case <-slowCtx.Done():
				return slowCtx.Err()
			}
		}
		return nil
	}
	slowErrCh := make(chan error, 1)
	go func() { slowErrCh <- srv.SessionStream(msSlow) }()

	// Fast healthy stream subscribed to run1.
	fastCtx, cancelFast := context.WithCancel(t.Context())
	defer cancelFast()
	msFast := newMockSessionStream(fastCtx, principal)
	msFast.sentCh = make(chan *architev1.ServerEvent, 512)
	fastErrCh := make(chan error, 1)
	go func() { fastErrCh <- srv.SessionStream(msFast) }()

	// Subscribe slow stream to run1 & run2, fast stream to run1.
	for _, rid := range []identity.BinaryUUID{run1, run2} {
		msSlow.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_SubscribeRun{
			SubscribeRun: &architev1.SubscribeRunRequest{RunId: rid.String(), AfterRunSeq: 1},
		}})
		cu := msSlow.recvServer(t, 2*time.Second)
		if cu.GetReplayCaughtUp() == nil {
			t.Fatalf("slow expected ReplayCaughtUp, got %+v", cu)
		}
	}
	msFast.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_SubscribeRun{
		SubscribeRun: &architev1.SubscribeRunRequest{RunId: run1.String(), AfterRunSeq: 1},
	}})
	if cu := msFast.recvServer(t, 2*time.Second); cu.GetReplayCaughtUp() == nil {
		t.Fatalf("fast expected ReplayCaughtUp, got %+v", cu)
	}

	// Enable stall on slow stream and publish 200 events; msFast drains each event so only msSlow overflows.
	enableStall.Store(true)
	nodeID := mustTestUUIDv7(t, 77)
	for seq := int64(2); seq <= 201; seq++ {
		if err := bus.Publish(ports.Event{
			EventID:      mustTestUUIDv7(t, 3000+seq),
			TenantID:     identity.SoloLocalTenantUUID,
			RunID:        run1,
			RunSeq:       seq,
			EventType:    "node.state_changed",
			OccurredAtUs: 1_700_000_000_000_000 + seq,
			Payload:      marshalNodeStateEvent(t, run1, seq, nodeID),
		}); err != nil {
			t.Fatalf("Publish(%d): %v", seq, err)
		}
		ev := msFast.recvServer(t, 3*time.Second)
		if ev.GetRunSeq() != seq {
			t.Fatalf("fast stream got seq=%d, want %d", ev.GetRunSeq(), seq)
		}
	}

	select {
	case <-stallEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("Send never entered stall before timeout")
	}

	// Publish one more event + brief yield so run1 forwarder fills outCh (cap 128) completely.
	if err := bus.Publish(ports.Event{
		EventID:      mustTestUUIDv7(t, 3999),
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        run1,
		RunSeq:       202,
		EventType:    "node.state_changed",
		OccurredAtUs: 1_700_000_000_000_202,
		Payload:      marshalNodeStateEvent(t, run1, 202, nodeID),
	}); err != nil {
		t.Fatalf("Publish(202): %v", err)
	}
	if ev := msFast.recvServer(t, 3*time.Second); ev.GetRunSeq() != 202 {
		t.Fatalf("fast stream got seq=%d, want 202", ev.GetRunSeq())
	}
	time.Sleep(20 * time.Millisecond)

	// With stream.Send stalled and outCh full, Recv() MUST consume nil event, submit_prompt, and UnsubscribeRun without blocking.
	ctrlDone := make(chan struct{})
	go func() {
		msSlow.pushClient(&architev1.ClientEvent{})
		msSlow.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_SubmitPrompt{
			SubmitPrompt: &architev1.StartRunRequest{
				IdempotencyKey: "stalled-prompt-1",
				ScopeId:        "repo/stalled",
				Objective:      "non-blocking submit_prompt",
			},
		}})
		msSlow.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_UnsubscribeRun{
			UnsubscribeRun: &architev1.UnsubscribeRunRequest{RunId: run2.String()},
		}})
		// Fourth unbuffered send proves Recv() finished UnsubscribeRun(run2) and returned to stream.Recv().
		msSlow.pushClient(&architev1.ClientEvent{Event: &architev1.ClientEvent_UnsubscribeRun{
			UnsubscribeRun: &architev1.UnsubscribeRunRequest{RunId: mustTestUUIDv7(t, 999).String()},
		}})
		close(ctrlDone)
	}()
	select {
	case <-ctrlDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("Recv() blocked while stream.Send stalled and outCh full")
	}

	// Publish to run2 after UnsubscribeRun(run2) completes; msSlow must NOT receive seq=2 for run2.
	if err := bus.Publish(ports.Event{
		EventID:      mustTestUUIDv7(t, 4002),
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        run2,
		RunSeq:       2,
		EventType:    "node.state_changed",
		OccurredAtUs: 1_700_000_000_000_002,
		Payload:      marshalNodeStateEvent(t, run2, 2, nodeID),
	}); err != nil {
		t.Fatalf("Publish run2 seq=2: %v", err)
	}

	// Release slow Send and verify RESYNC_REQUIRED, nil-event InvalidArgument, and submit_prompt RunState all arrive.
	close(stallRelease)
	var sawResync, sawInvalidArg, sawSubmitPrompt bool
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && (!sawResync || !sawInvalidArg || !sawSubmitPrompt) {
		ev := msSlow.recvServer(t, 2*time.Second)
		if ev.GetRunId() == run2.String() && ev.GetRunSeq() == 2 {
			t.Fatalf("received event for unsubscribed run2: %+v", ev)
		}
		if se := ev.GetSubscriptionError(); se != nil {
			if se.GetRunId() == run1.String() {
				info, infoErr := architeerr.FromStatusProto(se.GetStatus())
				if infoErr != nil || info.Reason != architeerr.ReasonResyncRequired {
					t.Fatalf("slow stream run1 error = (%+v, %v), want ERROR_CODE_RESYNC_REQUIRED", info, infoErr)
				}
				sawResync = true
			} else if se.GetRunId() == "" && status.Code(status.FromProto(se.GetStatus()).Err()) == codes.InvalidArgument {
				sawInvalidArg = true
			}
		}
		if rs := ev.GetRunState(); rs != nil && rs.GetState() == architev1.RunState_RUN_STATE_QUEUED && ev.GetRunSeq() == 1 {
			sawSubmitPrompt = true
		}
	}
	if !sawResync || !sawInvalidArg || !sawSubmitPrompt {
		t.Fatalf("missing expected events after unstall: resync=%v invalidArg=%v submitPrompt=%v", sawResync, sawInvalidArg, sawSubmitPrompt)
	}

	msSlow.closeClient()
	msFast.closeClient()
	if err := <-slowErrCh; err != nil {
		t.Fatalf("slow SessionStream err = %v", err)
	}
	if err := <-fastErrCh; err != nil {
		t.Fatalf("fast SessionStream err = %v", err)
	}
}
