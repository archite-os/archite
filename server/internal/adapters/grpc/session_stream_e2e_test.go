package grpcserver_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/app"
	"github.com/archite-os/archite/server/internal/config"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

type e2eEnv struct {
	runtime app.Runtime
	client  architev1.ArchiteuthisServiceClient
	sock    string
}

func startE2EServer(t *testing.T, busBuf int) *e2eEnv {
	t.Helper()
	root := t.TempDir()
	sockPath := filepath.Join(root, "archite.sock")
	dbPath := filepath.Join(root, "core.db")

	cfg := config.Config{
		Version:         "e2e-session-stream",
		SocketPath:      sockPath,
		CoreDBPath:      dbPath,
		ShutdownTimeout: 5 * time.Second,
		Outbox: config.OutboxConfig{
			PollInterval:              25 * time.Millisecond,
			PurgeInterval:             time.Minute,
			OutboxDispatchedRetention: time.Minute,
			ReplayRetention:           ports.MinReplayRetention,
			MaxPending:                2000,
			BatchSize:                 32,
			RetryBase:                 20 * time.Millisecond,
			RetryMax:                  time.Second,
			EventBusBufferSize:        busBuf,
		},
	}

	ctx, cancel := context.WithCancel(t.Context())
	readyCh := make(chan app.Runtime, 1)
	runErrCh := make(chan error, 1)
	logger := obs.New(obs.Config{Level: slog.LevelError, Writer: io.Discard})

	go func() {
		runErrCh <- app.RunWithOptions(ctx, cfg, logger, app.Options{
			OnReady: func(rt app.Runtime) {
				readyCh <- rt
			},
		})
	}()

	var rt app.Runtime
	select {
	case rt = <-readyCh:
	case err := <-runErrCh:
		cancel()
		t.Fatalf("app.RunWithOptions exited early: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatalf("timed out waiting for app.RunWithOptions ready")
	}

	t.Cleanup(func() {
		cancel()
		select {
		case err := <-runErrCh:
			if err != nil {
				t.Errorf("app.RunWithOptions exit err: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for app.RunWithOptions shutdown")
		}
	})

	conn, err := grpc.NewClient(
		"unix://"+sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("conn.Close: %v", err)
		}
	})

	return &e2eEnv{
		runtime: rt,
		client:  architev1.NewArchiteuthisServiceClient(conn),
		sock:    sockPath,
	}
}

func e2eUUIDv7(t *testing.T, offsetUs int64) identity.BinaryUUID {
	t.Helper()
	id, err := identity.NewUUIDv7At(time.UnixMicro(1_700_000_000_000_000 + offsetUs).UTC())
	if err != nil {
		t.Fatalf("NewUUIDv7At: %v", err)
	}
	return id
}

func marshalNodeUpsertedEvent(t *testing.T, runID, nodeID identity.BinaryUUID, seq int64, state architev1.NodeState) []byte {
	t.Helper()
	raw, err := proto.Marshal(&architev1.ServerEvent{
		RunId:  runID.String(),
		RunSeq: seq,
		Event: &architev1.ServerEvent_NodeUpserted{
			NodeUpserted: &architev1.NodeUpsertedEvent{
				Node: &architev1.NodeSnapshot{
					NodeId:            nodeID.String(),
					State:             state,
					LastAppliedRunSeq: seq,
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	return raw
}

func marshalLargeRunStateEvent(t *testing.T, runID identity.BinaryUUID, seq int64, reason string) []byte {
	t.Helper()
	raw, err := proto.Marshal(&architev1.ServerEvent{
		RunId:  runID.String(),
		RunSeq: seq,
		Event: &architev1.ServerEvent_RunState{
			RunState: &architev1.RunStateChangedEvent{
				State:         architev1.RunState_RUN_STATE_RUNNING,
				PreviousState: architev1.RunState_RUN_STATE_QUEUED,
				Reason:        reason,
			},
		},
	})
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	return raw
}

func TestSessionStreamE2E_SnapshotToStreamZeroGapHandoff(t *testing.T) {
	env := startE2EServer(t, 128)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// 1. Start run (seq=1) and seed 5 nodes (seq=2..6).
	startResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "e2e-snap-handoff",
		ScopeId:        "repo/e2e",
		Objective:      "zero-gap handoff",
	}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	runID, err := identity.ParseBinaryUUID(startResp.GetRunId())
	if err != nil {
		t.Fatalf("ParseBinaryUUID: %v", err)
	}

	nodeIDs := make([]identity.BinaryUUID, 5)
	for i := range nodeIDs {
		nodeIDs[i] = e2eUUIDv7(t, int64(10+i))
	}
	slices.SortFunc(nodeIDs, func(a, b identity.BinaryUUID) int {
		return slices.Compare(a[:], b[:])
	})

	for i, nid := range nodeIDs {
		seq := int64(i + 2)
		raw := marshalNodeUpsertedEvent(t, runID, nid, seq, architev1.NodeState_NODE_STATE_PENDING)
		if _, err := env.runtime.Store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:         identity.SoloLocalTenantUUID,
			RunID:            runID,
			EventID:          e2eUUIDv7(t, 100+seq),
			EventType:        "node.upserted",
			Payload:          raw,
			ServerEventBytes: raw,
			OccurredAtUs:     1_700_000_000_000_000 + seq,
			ReplayRetention:  ports.MinReplayRetention,
			Node: &ports.NodeMutation{
				NodeID:       nid,
				State:        ports.NodeStatePending,
				InfraRetries: 0,
			},
		}); err != nil {
			t.Fatalf("seed node[%d]: %v", i, err)
		}
	}

	// 2. Capture SyncRunSnapshot Page 1 (base_run_seq = 6, 2 nodes).
	p1, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:    runID.String(),
		PageSize: 2,
	})
	if err != nil {
		t.Fatalf("SyncRunSnapshot Page 1: %v", err)
	}
	if p1.GetBaseRunSeq() != 6 || len(p1.GetNodes()) != 2 || p1.GetNextPageToken() == "" {
		t.Fatalf("unexpected Page 1: base=%d nodes=%d tok=%q", p1.GetBaseRunSeq(), len(p1.GetNodes()), p1.GetNextPageToken())
	}

	// 3. Concurrent mutations (seq=7..20) during snapshot Pages 2..3.
	emitConcurrent := func(fromSeq, toSeq int64) {
		for seq := fromSeq; seq <= toSeq; seq++ {
			nid := nodeIDs[int(seq)%len(nodeIDs)]
			raw := marshalNodeUpsertedEvent(t, runID, nid, seq, architev1.NodeState_NODE_STATE_RUNNING)
			if _, err := env.runtime.Store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:         identity.SoloLocalTenantUUID,
				RunID:            runID,
				EventID:          e2eUUIDv7(t, 1000+seq),
				EventType:        "node.upserted",
				Payload:          raw,
				ServerEventBytes: raw,
				OccurredAtUs:     1_700_000_000_000_000 + seq,
				ReplayRetention:  ports.MinReplayRetention,
				Node: &ports.NodeMutation{
					NodeID:       nid,
					State:        ports.NodeStateRunning,
					InfraRetries: 1,
				},
			}); err != nil {
				t.Errorf("concurrent AtomicEmit(%d): %v", seq, err)
				return
			}
		}
	}

	var mutWG sync.WaitGroup
	mutWG.Add(1)
	go func() {
		defer mutWG.Done()
		emitConcurrent(7, 20)
	}()

	p2, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:     runID.String(),
		PageSize:  2,
		PageToken: p1.GetNextPageToken(),
	})
	if err != nil {
		t.Fatalf("SyncRunSnapshot Page 2: %v", err)
	}
	p3, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:     runID.String(),
		PageSize:  2,
		PageToken: p2.GetNextPageToken(),
	})
	if err != nil {
		t.Fatalf("SyncRunSnapshot Page 3: %v", err)
	}
	if p3.GetNextPageToken() != "" || len(p1.GetNodes())+len(p2.GetNodes())+len(p3.GetNodes()) != 5 {
		t.Fatalf("snapshot pagination incomplete: p2=%d p3=%d next=%q", len(p2.GetNodes()), len(p3.GetNodes()), p3.GetNextPageToken())
	}

	mutWG.Wait()

	// 4. Open SessionStream, SubscribeRun(after_run_seq = base_run_seq = 6) while mutating seq=21..30 + CancelRun(31).
	stream, err := env.client.SessionStream(ctx)
	if err != nil {
		t.Fatalf("SessionStream: %v", err)
	}

	cancelErrCh := make(chan error, 1)
	mutWG.Add(1)
	go func() {
		defer mutWG.Done()
		emitConcurrent(21, 30)
		if _, cErr := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
			IdempotencyKey: "e2e-cancel-31",
			RunId:          runID.String(),
			Reason:         "done",
		}); cErr != nil {
			cancelErrCh <- cErr
		}
	}()

	watchDone := make(chan struct{})
	go func() {
		select {
		case cErr := <-cancelErrCh:
			t.Errorf("CancelRun: %v", cErr)
			cancel()
		case <-watchDone:
		}
	}()
	defer close(watchDone)

	if err := stream.Send(&architev1.ClientEvent{
		Event: &architev1.ClientEvent_SubscribeRun{
			SubscribeRun: &architev1.SubscribeRunRequest{
				RunId:       runID.String(),
				AfterRunSeq: p1.GetBaseRunSeq(),
			},
		},
	}); err != nil {
		t.Fatalf("Send SubscribeRun: %v", err)
	}

	var seenSeqs []int64
	var caughtUpSeq int64
	sawCaughtUp := false
	for len(seenSeqs) < 25 { // seqs 7..31 = 25 events
		ev, recvErr := stream.Recv()
		if recvErr != nil {
			t.Fatalf("stream.Recv: %v", recvErr)
		}
		if cu := ev.GetReplayCaughtUp(); cu != nil {
			if sawCaughtUp {
				t.Fatalf("duplicate replay_caught_up")
			}
			sawCaughtUp = true
			caughtUpSeq = cu.GetThroughRunSeq()
			continue
		}
		if ev.GetSubscriptionError() != nil {
			t.Fatalf("unexpected subscription_error: %+v", ev.GetSubscriptionError())
		}
		if sawCaughtUp && ev.GetRunSeq() <= caughtUpSeq {
			t.Fatalf("post-caught-up event seq=%d <= through_run_seq=%d", ev.GetRunSeq(), caughtUpSeq)
		}
		seenSeqs = append(seenSeqs, ev.GetRunSeq())
	}
	mutWG.Wait()

	if !sawCaughtUp {
		t.Fatalf("never received replay_caught_up")
	}
	for i, seq := range seenSeqs {
		want := int64(7 + i)
		if seq != want {
			t.Fatalf("seenSeqs[%d] = %d, want %d (full=%v)", i, seq, want, seenSeqs)
		}
	}

	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("unexpected error after CloseSend: %v", err)
		}
		t.Fatalf("unexpected extra event after expected 25: run_id=%s seq=%d", ev.GetRunId(), ev.GetRunSeq())
	}
}

func TestSessionStreamE2E_SubmitPromptIsolatedErrorsAndUnsubscribe(t *testing.T) {
	env := startE2EServer(t, 64)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	stream, err := env.client.SessionStream(ctx, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("SessionStream: %v", err)
	}

	// 1. submit_prompt creates run A in QUEUED (run_seq=1) and emits RunStateChanged without auto-subscribing.
	if err := stream.Send(&architev1.ClientEvent{
		Event: &architev1.ClientEvent_SubmitPrompt{
			SubmitPrompt: &architev1.StartRunRequest{
				IdempotencyKey: "stream-prompt-1",
				ScopeId:        "repo/prompt",
				Objective:      "start via stream",
			},
		},
	}); err != nil {
		t.Fatalf("Send submit_prompt: %v", err)
	}

	ev1, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv submit_prompt response: %v", err)
	}
	if ev1.GetRunSeq() != 1 ||
		ev1.GetRunState() == nil ||
		ev1.GetRunState().GetState() != architev1.RunState_RUN_STATE_QUEUED ||
		ev1.GetRunState().GetPreviousState() != architev1.RunState_RUN_STATE_UNSPECIFIED {
		t.Fatalf("unexpected submit_prompt ServerEvent: %+v", ev1)
	}
	runAID, err := identity.ParseBinaryUUID(ev1.GetRunId())
	if err != nil {
		t.Fatalf("ParseBinaryUUID runA: %v", err)
	}

	// Verify idempotency conflict via submit_prompt emits isolated SubscriptionError without killing stream.
	if err := stream.Send(&architev1.ClientEvent{
		Event: &architev1.ClientEvent_SubmitPrompt{
			SubmitPrompt: &architev1.StartRunRequest{
				IdempotencyKey: "stream-prompt-1",
				ScopeId:        "repo/prompt",
				Objective:      "different objective",
			},
		},
	}); err != nil {
		t.Fatalf("Send conflicting submit_prompt: %v", err)
	}
	conflictEv, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv conflictEv: %v", err)
	}
	if info, infoErr := architeerr.FromStatusProto(conflictEv.GetSubscriptionError().GetStatus()); infoErr != nil || info.Reason != architeerr.ReasonIdempotencyConflict {
		t.Fatalf("conflictEv = (%+v, %v), want ERROR_CODE_IDEMPOTENCY_CONFLICT", info, infoErr)
	}

	// Create runs B and C (B for out-of-window test, C as healthy peer).
	rBResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "e2e-run-b",
		ScopeId:        "repo/b",
		Objective:      "out of window test",
	})
	if err != nil {
		t.Fatalf("StartRun B: %v", err)
	}
	runBID, _ := identity.ParseBinaryUUID(rBResp.GetRunId())

	rCResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "e2e-run-c",
		ScopeId:        "repo/c",
		Objective:      "healthy peer",
	})
	if err != nil {
		t.Fatalf("StartRun C: %v", err)
	}
	runCID, _ := identity.ParseBinaryUUID(rCResp.GetRunId())

	// Subscribe to healthy runA and healthy runC. Each has exactly one event
	// (StartRun seq=1) and we subscribe after_run_seq=1, so through_run_seq
	// must be 1.
	for _, rid := range []identity.BinaryUUID{runAID, runCID} {
		if err := stream.Send(&architev1.ClientEvent{
			Event: &architev1.ClientEvent_SubscribeRun{
				SubscribeRun: &architev1.SubscribeRunRequest{RunId: rid.String(), AfterRunSeq: 1},
			},
		}); err != nil {
			t.Fatalf("SubscribeRun(%s): %v", rid, err)
		}
		cu, err := stream.Recv()
		if err != nil || cu.GetReplayCaughtUp() == nil {
			t.Fatalf("expected ReplayCaughtUp for %s, got (%+v, %v)", rid, cu, err)
		}
		if got := cu.GetReplayCaughtUp().GetThroughRunSeq(); got != 1 {
			t.Fatalf("through_run_seq for %s = %d, want 1", rid, got)
		}
	}

	// 2. Subscribe to runB with out-of-window after_run_seq=5 (> latest=1) -> isolated RESUME_OUT_OF_WINDOW.
	if err := stream.Send(&architev1.ClientEvent{
		Event: &architev1.ClientEvent_SubscribeRun{
			SubscribeRun: &architev1.SubscribeRunRequest{RunId: runBID.String(), AfterRunSeq: 5},
		},
	}); err != nil {
		t.Fatalf("SubscribeRun out-of-window high: %v", err)
	}
	oowHigh, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv oowHigh: %v", err)
	}
	infoHigh, infoErr := architeerr.FromStatusProto(oowHigh.GetSubscriptionError().GetStatus())
	if infoErr != nil || infoHigh.Reason != architeerr.ReasonResumeOutOfWindow ||
		oowHigh.GetSubscriptionError().GetRunId() != runBID.String() ||
		infoHigh.Metadata[architeerr.MetadataOldestSeq] != "1" ||
		infoHigh.Metadata[architeerr.MetadataNewestSeq] != "1" {
		t.Fatalf("oowHigh = (%+v, %v, %+v)", infoHigh, infoErr, oowHigh)
	}

	// Also test low-end out-of-window (after_run_seq < min_retained_run_seq - 1).
	rawB := marshalLargeRunStateEvent(t, runBID, 2, "advance seq 2")
	if _, err := env.runtime.Store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runBID,
		EventID:          e2eUUIDv7(t, 5002),
		EventType:        "run.state_changed",
		Payload:          rawB,
		ServerEventBytes: rawB,
		OccurredAtUs:     1_700_000_000_000_000,
		ReplayRetention:  ports.MinReplayRetention,
	}); err != nil {
		t.Fatalf("AtomicEmit runB seq=2: %v", err)
	}
	rawB3 := marshalLargeRunStateEvent(t, runBID, 3, "advance seq 3")
	if _, err := env.runtime.Store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runBID,
		EventID:          e2eUUIDv7(t, 5003),
		EventType:        "run.state_changed",
		Payload:          rawB3,
		ServerEventBytes: rawB3,
		OccurredAtUs:     1_700_000_000_000_001,
		ReplayRetention:  ports.MinReplayRetention,
	}); err != nil {
		t.Fatalf("AtomicEmit runB seq=3: %v", err)
	}
	// (Low-end out-of-window — after_run_seq < min_retained-1 — is covered in
	// TestSessionStreamE2E_OutOfWindowPurgedReplayAndSlowClientIsolation.)
	// Healthy subscriptions runA and runC must still be alive and receive CancelRun.
	if _, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
		IdempotencyKey: "cancel-a-live",
		RunId:          runAID.String(),
		Reason:         "live check",
	}); err != nil {
		t.Fatalf("CancelRun A: %v", err)
	}
	liveA, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv liveA: %v", err)
	}
	if liveA.GetRunId() != runAID.String() || liveA.GetRunSeq() != 2 || liveA.GetRunState().GetState() != architev1.RunState_RUN_STATE_CANCELLED {
		t.Fatalf("liveA = %+v, want CANCELLED seq=2 for runA", liveA)
	}

	// 3. UnsubscribeRun(runA) stops delivery for runA while keeping stream and runC active.
	if err := stream.Send(&architev1.ClientEvent{
		Event: &architev1.ClientEvent_UnsubscribeRun{
			UnsubscribeRun: &architev1.UnsubscribeRunRequest{RunId: runAID.String()},
		},
	}); err != nil {
		t.Fatalf("UnsubscribeRun A: %v", err)
	}
	// Emit event seq=3 on runA (unsubscribed) and seq=2 on runC (still subscribed).
	rawA3 := marshalLargeRunStateEvent(t, runAID, 3, "after unsub")
	if _, err := env.runtime.Store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runAID,
		EventID:          e2eUUIDv7(t, 6003),
		EventType:        "run.state_changed",
		Payload:          rawA3,
		ServerEventBytes: rawA3,
		OccurredAtUs:     1_700_000_000_000_003,
		ReplayRetention:  ports.MinReplayRetention,
	}); err != nil {
		t.Fatalf("AtomicEmit runA seq=3: %v", err)
	}
	if _, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
		IdempotencyKey: "cancel-c-live",
		RunId:          runCID.String(),
		Reason:         "still subscribed",
	}); err != nil {
		t.Fatalf("CancelRun C: %v", err)
	}
	liveC, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv liveC: %v", err)
	}
	if liveC.GetRunId() != runCID.String() || liveC.GetRunSeq() != 2 || liveC.GetRunState().GetState() != architev1.RunState_RUN_STATE_CANCELLED {
		t.Fatalf("expected runC event after unsubscribing runA, got %+v", liveC)
	}

	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("unexpected error after CloseSend: %v", err)
		}
		t.Fatalf("unexpected extra event after CloseSend: run_id=%s seq=%d", ev.GetRunId(), ev.GetRunSeq())
	}
}

func TestSessionStreamE2E_OutOfWindowPurgedReplayAndSlowClientIsolation(t *testing.T) {
	env := startE2EServer(t, 64)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	// Create run with an expired replay event at seq=1 and retained event at seq=2.
	runID := e2eUUIDv7(t, 7001)
	raw1 := marshalLargeRunStateEvent(t, runID, 1, "expired")
	if _, err := env.runtime.Store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID,
		EventID:          e2eUUIDv7(t, 7002),
		ScopeID:          "repo/purge",
		Objective:        "purge oow",
		EffectiveTier:    ports.ExecutionTierStandard,
		OccurredAtUs:     1_000_000, // far in past so retain_until_us < nowUs
		ReplayRetention:  ports.MinReplayRetention,
		MaxOutboxPending: 1000,
		ServerEventBytes: raw1,
	}); err != nil {
		t.Fatalf("CreateRunSummary: %v", err)
	}
	nowUs := time.Now().UTC().UnixMicro()
	raw2 := marshalLargeRunStateEvent(t, runID, 2, "retained")
	if _, err := env.runtime.Store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID,
		EventID:          e2eUUIDv7(t, 7003),
		EventType:        "run.state_changed",
		Payload:          raw2,
		ServerEventBytes: raw2,
		OccurredAtUs:     nowUs,
		ReplayRetention:  ports.MinReplayRetention,
	}); err != nil {
		t.Fatalf("AtomicEmit seq=2: %v", err)
	}
	if _, err := env.runtime.Store.PurgeExpiredReplayBatch(ctx, nowUs, 10); err != nil {
		t.Fatalf("PurgeExpiredReplayBatch: %v", err)
	}

	// Open healthy fast client and slow stalled client on separate gRPC connections.
	fastConn, err := grpc.NewClient("unix://"+env.sock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("fast NewClient: %v", err)
	}
	t.Cleanup(func() { _ = fastConn.Close() })
	fastClient := architev1.NewArchiteuthisServiceClient(fastConn)

	slowConn, err := grpc.NewClient(
		"unix://"+env.sock,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithInitialWindowSize(64*1024),
		grpc.WithInitialConnWindowSize(64*1024),
	)
	if err != nil {
		t.Fatalf("slow NewClient: %v", err)
	}
	t.Cleanup(func() { _ = slowConn.Close() })
	slowClient := architev1.NewArchiteuthisServiceClient(slowConn)

	fastStream, err := fastClient.SessionStream(ctx, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("fast SessionStream: %v", err)
	}

	// Verify purged replay window emits ERROR_CODE_RESUME_OUT_OF_WINDOW with oldest_seq=2, newest_seq=2.
	if err := fastStream.Send(&architev1.ClientEvent{
		Event: &architev1.ClientEvent_SubscribeRun{
			SubscribeRun: &architev1.SubscribeRunRequest{RunId: runID.String(), AfterRunSeq: 0},
		},
	}); err != nil {
		t.Fatalf("Send purged sub: %v", err)
	}
	oowEv, err := fastStream.Recv()
	if err != nil {
		t.Fatalf("Recv oowEv: %v", err)
	}
	oowInfo, infoErr := architeerr.FromStatusProto(oowEv.GetSubscriptionError().GetStatus())
	if infoErr != nil || oowInfo.Reason != architeerr.ReasonResumeOutOfWindow ||
		oowInfo.Metadata[architeerr.MetadataOldestSeq] != "2" ||
		oowInfo.Metadata[architeerr.MetadataNewestSeq] != "2" {
		t.Fatalf("purged oow = (%+v, %v)", oowInfo, infoErr)
	}

	// Subscribe fastStream and slowStream starting from after_run_seq=2.
	slowCtx, cancelSlow := context.WithCancel(ctx)
	defer cancelSlow()
	slowStream, err := slowClient.SessionStream(slowCtx, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("slow SessionStream: %v", err)
	}

	for _, st := range []grpc.BidiStreamingClient[architev1.ClientEvent, architev1.ServerEvent]{fastStream, slowStream} {
		if err := st.Send(&architev1.ClientEvent{
			Event: &architev1.ClientEvent_SubscribeRun{
				SubscribeRun: &architev1.SubscribeRunRequest{RunId: runID.String(), AfterRunSeq: 2},
			},
		}); err != nil {
			t.Fatalf("SubscribeRun: %v", err)
		}
		cu, err := st.Recv()
		if err != nil || cu.GetReplayCaughtUp() == nil || cu.GetReplayCaughtUp().GetThroughRunSeq() != 2 {
			t.Fatalf("expected ReplayCaughtUp(2), got (%+v, %v)", cu, err)
		}
	}

	// Stop calling slowStream.Recv() and flood 240 x 4KiB live events (~960KiB >> 64KiB HTTP/2 window + 128 outCh + 64 bus buffer).
	// Pacing in batches of 16 while fastStream actively drains ensures only slowStream overflows.
	largeReason := strings.Repeat("x", 4096)
	const totalEvents = 240
	const batchSize = 16
	for start := int64(3); start <= 2+totalEvents; start += batchSize {
		end := min(start+batchSize-1, 2+totalEvents)
		for i := start; i <= end; i++ {
			raw := marshalLargeRunStateEvent(t, runID, i, largeReason)
			if pErr := env.runtime.Bus.Publish(ports.Event{
				EventID:      e2eUUIDv7(t, 8000+i),
				TenantID:     identity.SoloLocalTenantUUID,
				RunID:        runID,
				RunSeq:       i,
				EventType:    "run.state_changed",
				OccurredAtUs: nowUs + i,
				Payload:      raw,
			}); pErr != nil {
				t.Fatalf("Bus.Publish(%d): %v", i, pErr)
			}
		}
		for i := start; i <= end; i++ {
			ev, recvErr := fastStream.Recv()
			if recvErr != nil {
				t.Fatalf("fastStream.Recv(%d): %v", i, recvErr)
			}
			if ev.GetRunSeq() != i {
				t.Fatalf("fastStream seq = %d, want %d", ev.GetRunSeq(), i)
			}
		}
	}

	// Drain slowStream and confirm it receives ERROR_CODE_RESYNC_REQUIRED (or was isolated without blocking fastStream).
	var sawSlowResync bool
	for {
		ev, recvErr := slowStream.Recv()
		if recvErr != nil {
			break
		}
		if se := ev.GetSubscriptionError(); se != nil {
			info, infoErr := architeerr.FromStatusProto(se.GetStatus())
			if infoErr == nil && info.Reason == architeerr.ReasonResyncRequired {
				sawSlowResync = true
				break
			}
		}
	}
	if !sawSlowResync {
		t.Fatalf("slowStream did not receive ERROR_CODE_RESYNC_REQUIRED")
	}

	cancelSlow()
	if err := fastStream.CloseSend(); err != nil {
		t.Fatalf("fast CloseSend: %v", err)
	}
	for {
		ev, err := fastStream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("fast unexpected error after CloseSend: %v", err)
		}
		t.Fatalf("fast unexpected extra event after CloseSend: seq=%d", ev.GetRunSeq())
	}
}
