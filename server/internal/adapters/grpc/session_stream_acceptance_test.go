package grpcserver_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/protobuf/proto"
)

func TestAcceptance_SessionStreamSnapshotHandoffAndConcurrentSend(t *testing.T) {
	t.Run("snapshot_to_stream_zero_gap_handoff", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		startResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: "stream-handoff-start",
			ScopeId:        "scope-stream-handoff",
			Objective:      "snapshot to stream convergence",
		})
		if err != nil {
			t.Fatalf("StartRun: %v", err)
		}
		runID, err := identity.ParseBinaryUUID(startResp.GetRunId())
		if err != nil {
			t.Fatal(err)
		}

		nodeIDs := make([]identity.BinaryUUID, 5)
		for i := range nodeIDs {
			nodeIDs[i] = identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "stream-node-"+strconv.Itoa(i))
		}
		for i := 0; i < 4; i++ {
			env.advance(time.Millisecond)
			seq := int64(i + 2)
			eid, err := identity.NewUUIDv7At(env.now())
			if err != nil {
				t.Fatal(err)
			}
			payload := marshalNodeStateEvent(t, runID, eid, seq, nodeIDs[i], architev1.NodeState_NODE_STATE_PENDING, env.now().UnixMicro())
			if _, err := env.store.AtomicEmit(ctx, ports.AtomicEmitParams{
				TenantID:         identity.SoloLocalTenantUUID,
				RunID:            runID,
				EventID:          eid,
				EventType:        "node.state_changed",
				Payload:          payload,
				ServerEventBytes: payload,
				OccurredAtUs:     env.now().UnixMicro(),
				Node: &ports.NodeMutation{
					NodeID: nodeIDs[i],
					State:  ports.NodeStatePending,
				},
			}); err != nil {
				t.Fatalf("AtomicEmit(%d): %v", i, err)
			}
		}

		p1, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
			RunId:    runID.String(),
			PageSize: 2,
		})
		if err != nil {
			t.Fatalf("SyncRunSnapshot Page 1: %v", err)
		}
		baseSeq := p1.GetBaseRunSeq()
		if baseSeq != 5 || p1.GetNextPageToken() == "" {
			t.Fatalf("unexpected Page 1: base=%d token=%q", baseSeq, p1.GetNextPageToken())
		}

		// Emit seq=6 while still walking remaining snapshot pages.
		env.advance(time.Millisecond)
		eid6, err := identity.NewUUIDv7At(env.now())
		if err != nil {
			t.Fatal(err)
		}
		p6 := marshalNodeStateEvent(t, runID, eid6, 6, nodeIDs[4], architev1.NodeState_NODE_STATE_RUNNING, env.now().UnixMicro())
		if _, err := env.store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:         identity.SoloLocalTenantUUID,
			RunID:            runID,
			EventID:          eid6,
			EventType:        "node.state_changed",
			Payload:          p6,
			ServerEventBytes: p6,
			OccurredAtUs:     env.now().UnixMicro(),
			Node: &ports.NodeMutation{
				NodeID: nodeIDs[4],
				State:  ports.NodeStateRunning,
			},
		}); err != nil {
			t.Fatalf("AtomicEmit(seq=6): %v", err)
		}

		for tok := p1.GetNextPageToken(); tok != ""; {
			pg, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
				RunId:     runID.String(),
				PageSize:  2,
				PageToken: tok,
			})
			if err != nil {
				t.Fatalf("SyncRunSnapshot page: %v", err)
			}
			tok = pg.GetNextPageToken()
		}

		stream, err := env.client.SessionStream(ctx)
		if err != nil {
			t.Fatalf("SessionStream: %v", err)
		}
		if err := stream.Send(&architev1.ClientEvent{
			Event: &architev1.ClientEvent_SubscribeRun{
				SubscribeRun: &architev1.SubscribeRunRequest{
					RunId:       runID.String(),
					AfterRunSeq: baseSeq,
				},
			},
		}); err != nil {
			t.Fatalf("SubscribeRun: %v", err)
		}

		// Emit concurrent live mutations (seq=7, seq=8) during replay-to-live handoff.
		env.advance(time.Millisecond)
		eid7, err := identity.NewUUIDv7At(env.now())
		if err != nil {
			t.Fatal(err)
		}
		p7 := marshalNodeStateEvent(t, runID, eid7, 7, nodeIDs[4], architev1.NodeState_NODE_STATE_COMPLETED, env.now().UnixMicro())
		if _, err := env.store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:         identity.SoloLocalTenantUUID,
			RunID:            runID,
			EventID:          eid7,
			EventType:        "node.state_changed",
			Payload:          p7,
			ServerEventBytes: p7,
			OccurredAtUs:     env.now().UnixMicro(),
			Node: &ports.NodeMutation{
				NodeID: nodeIDs[4],
				State:  ports.NodeStateCompleted,
			},
		}); err != nil {
			t.Fatalf("AtomicEmit(seq=7): %v", err)
		}
		if _, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
			IdempotencyKey: "stream-handoff-cancel",
			RunId:          runID.String(),
			Reason:         "handoff complete",
		}); err != nil {
			t.Fatalf("CancelRun(seq=8): %v", err)
		}

		var gotSeqs []int64
		var caughtUpAt int64
		sawCaughtUp := false
		for len(gotSeqs) < 3 || !sawCaughtUp {
			ev, err := stream.Recv()
			if err != nil {
				t.Fatalf("stream.Recv: %v", err)
			}
			if cu := ev.GetReplayCaughtUp(); cu != nil {
				if sawCaughtUp {
					t.Fatalf("duplicate ReplayCaughtUp: %+v", cu)
				}
				sawCaughtUp = true
				caughtUpAt = cu.GetThroughRunSeq()
				if caughtUpAt < baseSeq {
					t.Fatalf("through_run_seq = %d < base_run_seq = %d", caughtUpAt, baseSeq)
				}
				continue
			}
			if subErr := ev.GetSubscriptionError(); subErr != nil {
				t.Fatalf("unexpected subscription_error: %+v", subErr)
			}
			if sawCaughtUp && ev.GetRunSeq() <= caughtUpAt {
				t.Fatalf("live event seq %d <= through_run_seq %d", ev.GetRunSeq(), caughtUpAt)
			}
			gotSeqs = append(gotSeqs, ev.GetRunSeq())
		}
		if !slices.Equal(gotSeqs, []int64{6, 7, 8}) {
			t.Fatalf("handoff event sequences = %v, want [6 7 8]", gotSeqs)
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatalf("CloseSend: %v", err)
		}
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("expected EOF after CloseSend, got %v", err)
		}
	})

	t.Run("concurrent_multi_run_serialized_send", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		multiStream, err := env.client.SessionStream(ctx)
		if err != nil {
			t.Fatalf("SessionStream(multi): %v", err)
		}
		const numRuns = 4
		const perRunEvents = 20
		multiRunIDs := make([]identity.BinaryUUID, numRuns)
		for i := 0; i < numRuns; i++ {
			sr, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
				IdempotencyKey: "multi-stream-run-" + strconv.Itoa(i),
				ScopeId:        "scope-multi",
				Objective:      "concurrent send",
			})
			if err != nil {
				t.Fatalf("StartRun(%d): %v", i, err)
			}
			uid, err := identity.ParseBinaryUUID(sr.GetRunId())
			if err != nil {
				t.Fatal(err)
			}
			multiRunIDs[i] = uid
			if err := multiStream.Send(&architev1.ClientEvent{
				Event: &architev1.ClientEvent_SubscribeRun{
					SubscribeRun: &architev1.SubscribeRunRequest{
						RunId:       uid.String(),
						AfterRunSeq: 0,
					},
				},
			}); err != nil {
				t.Fatalf("SubscribeRun(%d): %v", i, err)
			}
		}

		caughtUp := make(map[string]bool)
		seenSeqs := make(map[string][]int64)
		for len(caughtUp) < numRuns {
			ev, err := multiStream.Recv()
			if err != nil {
				t.Fatalf("multiStream.Recv(warmup): %v", err)
			}
			if ev.GetReplayCaughtUp() != nil {
				caughtUp[ev.GetRunId()] = true
				continue
			}
			if ev.GetRunState() != nil {
				seenSeqs[ev.GetRunId()] = append(seenSeqs[ev.GetRunId()], ev.GetRunSeq())
			}
		}

		var emitWG sync.WaitGroup
		for rIdx := 0; rIdx < numRuns; rIdx++ {
			rid := multiRunIDs[rIdx]
			nid := identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "multi-node-"+strconv.Itoa(rIdx))
			emitWG.Add(1)
			go func() {
				defer emitWG.Done()
				for j := 0; j < perRunEvents; j++ {
					seq := int64(j + 2)
					ts := env.now()
					eid, idErr := identity.NewUUIDv7At(ts)
					if idErr != nil {
						t.Errorf("NewUUIDv7At: %v", idErr)
						return
					}
					raw, mErr := proto.Marshal(&architev1.ServerEvent{
						RunId:            rid.String(),
						EventId:          eid.String(),
						RunSeq:           seq,
						OccurredAtUnixUs: ts.UnixMicro(),
						Event: &architev1.ServerEvent_NodeState{
							NodeState: &architev1.NodeStateChangedEvent{
								NodeId: nid.String(),
								State:  architev1.NodeState_NODE_STATE_RUNNING,
							},
						},
					})
					if mErr != nil {
						t.Errorf("proto.Marshal: %v", mErr)
						return
					}
					if _, emitErr := env.store.AtomicEmit(ctx, ports.AtomicEmitParams{
						TenantID:         identity.SoloLocalTenantUUID,
						RunID:            rid,
						EventID:          eid,
						EventType:        "node.state_changed",
						Payload:          raw,
						ServerEventBytes: raw,
						OccurredAtUs:     ts.UnixMicro(),
					}); emitErr != nil {
						t.Errorf("AtomicEmit: %v", emitErr)
						return
					}
				}
			}()
		}

		totalExpected := numRuns * (perRunEvents + 1)
		receivedTotal := 0
		for _, seqs := range seenSeqs {
			receivedTotal += len(seqs)
		}
		for receivedTotal < totalExpected {
			ev, err := multiStream.Recv()
			if err != nil {
				t.Fatalf("multiStream.Recv(concurrent): %v", err)
			}
			if subErr := ev.GetSubscriptionError(); subErr != nil {
				t.Fatalf("unexpected multiStream error: %+v", subErr)
			}
			if ev.GetReplayCaughtUp() != nil {
				continue
			}
			seenSeqs[ev.GetRunId()] = append(seenSeqs[ev.GetRunId()], ev.GetRunSeq())
			receivedTotal++
		}
		emitWG.Wait()

		wantSeqs := make([]int64, perRunEvents+1)
		for i := range wantSeqs {
			wantSeqs[i] = int64(i + 1)
		}
		for _, rid := range multiRunIDs {
			if got := seenSeqs[rid.String()]; !slices.Equal(got, wantSeqs) {
				t.Fatalf("run %s seqs = %v, want %v", rid, got, wantSeqs)
			}
		}
		if err := multiStream.CloseSend(); err != nil {
			t.Fatalf("multiStream.CloseSend: %v", err)
		}
		if _, err := multiStream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("expected EOF on multiStream, got %v", err)
		}
	})
}

func TestAcceptance_SessionStreamSubmitPromptAndUnsubscribe(t *testing.T) {
	t.Run("submit_prompt_and_isolated_conflict_error", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		stream, err := env.client.SessionStream(ctx)
		if err != nil {
			t.Fatalf("SessionStream: %v", err)
		}

		if err := stream.Send(&architev1.ClientEvent{
			Event: &architev1.ClientEvent_SubmitPrompt{
				SubmitPrompt: &architev1.StartRunRequest{
					IdempotencyKey: "submit-prompt-1",
					ScopeId:        "scope-prompt",
					Objective:      "created via stream",
				},
			},
		}); err != nil {
			t.Fatalf("Send(submit_prompt): %v", err)
		}
		ev1, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv(submit_prompt): %v", err)
		}
		if ev1.GetRunId() == "" || ev1.GetRunSeq() != 1 || ev1.GetRunState().GetState() != architev1.RunState_RUN_STATE_QUEUED {
			t.Fatalf("unexpected submit_prompt ServerEvent: %+v", ev1)
		}
		statusResp, err := env.client.GetRunStatus(ctx, &architev1.GetRunStatusRequest{RunId: ev1.GetRunId()})
		if err != nil {
			t.Fatalf("GetRunStatus(submit_prompt): %v", err)
		}
		if statusResp.GetSummary().GetObjective() != "created via stream" || statusResp.GetSummary().GetState() != architev1.RunState_RUN_STATE_QUEUED {
			t.Fatalf("unexpected persisted RunSummary: %+v", statusResp.GetSummary())
		}

		// Conflicting submit_prompt emits isolated SubscriptionError without killing stream.
		if err := stream.Send(&architev1.ClientEvent{
			Event: &architev1.ClientEvent_SubmitPrompt{
				SubmitPrompt: &architev1.StartRunRequest{
					IdempotencyKey: "submit-prompt-1",
					ScopeId:        "scope-prompt",
					Objective:      "conflicting objective",
				},
			},
		}); err != nil {
			t.Fatalf("Send(conflicting submit_prompt): %v", err)
		}
		errEv, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv(conflicting submit_prompt): %v", err)
		}
		subErr := errEv.GetSubscriptionError()
		if subErr == nil {
			t.Fatalf("expected SubscriptionError, got %+v", errEv)
		}
		info, extractErr := architeerr.FromStatusProto(subErr.GetStatus())
		if extractErr != nil || info.Reason != architeerr.ReasonIdempotencyConflict {
			t.Fatalf("FromStatusProto = (%+v, %v), want %s", info, extractErr, architeerr.ReasonIdempotencyConflict)
		}

		// Stream remains alive after isolated error.
		if err := stream.Send(&architev1.ClientEvent{
			Event: &architev1.ClientEvent_SubmitPrompt{
				SubmitPrompt: &architev1.StartRunRequest{
					IdempotencyKey: "submit-prompt-after-err",
					ScopeId:        "scope-prompt",
					Objective:      "still alive",
				},
			},
		}); err != nil {
			t.Fatalf("Send(post-error submit_prompt): %v", err)
		}
		if postEv, err := stream.Recv(); err != nil || postEv.GetRunState() == nil {
			t.Fatalf("Recv(post-error submit_prompt) = (%+v, %v)", postEv, err)
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatalf("CloseSend: %v", err)
		}
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("expected EOF after CloseSend, got %v", err)
		}
	})

	t.Run("unsubscribe_stops_target_without_affecting_other_runs", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		stream, err := env.client.SessionStream(ctx)
		if err != nil {
			t.Fatalf("SessionStream: %v", err)
		}

		submitViaStream := func(key, obj string) string {
			t.Helper()
			if err := stream.Send(&architev1.ClientEvent{
				Event: &architev1.ClientEvent_SubmitPrompt{
					SubmitPrompt: &architev1.StartRunRequest{
						IdempotencyKey: key,
						ScopeId:        "scope-prompt",
						Objective:      obj,
					},
				},
			}); err != nil {
				t.Fatalf("Send(%s): %v", key, err)
			}
			ev, err := stream.Recv()
			if err != nil {
				t.Fatalf("Recv(%s): %v", key, err)
			}
			return ev.GetRunId()
		}

		runA := submitViaStream("submit-prompt-a", "first run")
		runB := submitViaStream("submit-prompt-b", "second run")

		for _, rid := range []string{runA, runB} {
			if err := stream.Send(&architev1.ClientEvent{
				Event: &architev1.ClientEvent_SubscribeRun{
					SubscribeRun: &architev1.SubscribeRunRequest{
						RunId:       rid,
						AfterRunSeq: 1,
					},
				},
			}); err != nil {
				t.Fatalf("SubscribeRun(%s): %v", rid, err)
			}
			cu, err := stream.Recv()
			if err != nil {
				t.Fatalf("Recv(caught_up %s): %v", rid, err)
			}
			if cu.GetReplayCaughtUp() == nil || cu.GetRunId() != rid {
				t.Fatalf("expected ReplayCaughtUp for %s, got %+v", rid, cu)
			}
		}

		// Send UnsubscribeRun(runA) followed by a probe submit_prompt so server Recv() ordering guarantees unsubscribe completed.
		if err := stream.Send(&architev1.ClientEvent{
			Event: &architev1.ClientEvent_UnsubscribeRun{
				UnsubscribeRun: &architev1.UnsubscribeRunRequest{RunId: runA},
			},
		}); err != nil {
			t.Fatalf("UnsubscribeRun(runA): %v", err)
		}
		if err := stream.Send(&architev1.ClientEvent{
			Event: &architev1.ClientEvent_SubmitPrompt{
				SubmitPrompt: &architev1.StartRunRequest{
					IdempotencyKey: "submit-prompt-barrier",
					ScopeId:        "scope-prompt",
					Objective:      "sync barrier",
				},
			},
		}); err != nil {
			t.Fatalf("Send(barrier): %v", err)
		}
		if barrierEv, err := stream.Recv(); err != nil || barrierEv.GetRunState() == nil {
			t.Fatalf("Recv(barrier) = (%+v, %v)", barrierEv, err)
		}

		if _, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
			IdempotencyKey: "unsub-cancel-a",
			RunId:          runA,
			Reason:         "should not be delivered",
		}); err != nil {
			t.Fatalf("CancelRun(runA): %v", err)
		}
		if _, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
			IdempotencyKey: "unsub-cancel-b",
			RunId:          runB,
			Reason:         "should be delivered",
		}); err != nil {
			t.Fatalf("CancelRun(runB): %v", err)
		}

		cancelEv, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv(runB cancel): %v", err)
		}
		if cancelEv.GetRunId() != runB || cancelEv.GetRunState().GetState() != architev1.RunState_RUN_STATE_CANCELLED {
			t.Fatalf("expected runB CANCELLED event, got %+v", cancelEv)
		}

		if err := stream.CloseSend(); err != nil {
			t.Fatalf("CloseSend: %v", err)
		}
		// The single CancelRun event for runB was already consumed above
		// (cancelEv). Any further runB event is a duplicate delivery; runA
		// was unsubscribed and must never appear.
		for {
			extra, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("unexpected error draining stream after CloseSend: %v", err)
			}
			if extra.GetRunId() == runA {
				t.Fatalf("received event for unsubscribed runA: %+v", extra)
			}
			if extra.GetRunId() == runB {
				t.Fatalf("runB duplicated after cancelEv was already consumed: %+v", extra)
			}
		}
	})
}

func TestAcceptance_SessionStreamOutOfWindowAndSlowSubscriberIsolation(t *testing.T) {
	t.Run("out_of_window_after_run_seq_isolated_from_healthy_sub", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		tBase := env.now()
		env.clock.Store(tBase.Add(-4*time.Minute - 30*time.Second).UnixMicro())
		prunedResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: "stream-pruned-start",
			ScopeId:        "scope-window",
			Objective:      "pruned replay",
		})
		if err != nil {
			t.Fatalf("StartRun(pruned): %v", err)
		}
		prunedRunID, err := identity.ParseBinaryUUID(prunedResp.GetRunId())
		if err != nil {
			t.Fatal(err)
		}

		env.clock.Store(tBase.UnixMicro())
		eid2, err := identity.NewUUIDv7At(env.now())
		if err != nil {
			t.Fatal(err)
		}
		p2 := marshalNodeStateEvent(t, prunedRunID, eid2, 2, identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "win-node"), architev1.NodeState_NODE_STATE_RUNNING, env.now().UnixMicro())
		if _, err := env.store.AtomicEmit(ctx, ports.AtomicEmitParams{
			TenantID:         identity.SoloLocalTenantUUID,
			RunID:            prunedRunID,
			EventID:          eid2,
			EventType:        "node.state_changed",
			Payload:          p2,
			ServerEventBytes: p2,
			OccurredAtUs:     env.now().UnixMicro(),
		}); err != nil {
			t.Fatalf("AtomicEmit(pruned seq=2): %v", err)
		}

		env.clock.Store(tBase.Add(31 * time.Second).UnixMicro())
		if stats, err := env.purger.PurgeOnce(ctx); err != nil || stats.ReplayDeleted == 0 {
			t.Fatalf("PurgeOnce(pruned) = (%+v, %v), want ReplayDeleted > 0", stats, err)
		}

		healthyResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: "stream-healthy-start",
			ScopeId:        "scope-window",
			Objective:      "healthy sub",
		})
		if err != nil {
			t.Fatalf("StartRun(healthy): %v", err)
		}

		winStream, err := env.client.SessionStream(ctx)
		if err != nil {
			t.Fatalf("SessionStream(window): %v", err)
		}
		if err := winStream.Send(&architev1.ClientEvent{
			Event: &architev1.ClientEvent_SubscribeRun{
				SubscribeRun: &architev1.SubscribeRunRequest{
					RunId:       healthyResp.GetRunId(),
					AfterRunSeq: 1,
				},
			},
		}); err != nil {
			t.Fatalf("SubscribeRun(healthy): %v", err)
		}
		if cu, err := winStream.Recv(); err != nil || cu.GetReplayCaughtUp() == nil {
			t.Fatalf("expected ReplayCaughtUp for healthy run, got (%+v, %v)", cu, err)
		}

		for _, badSeq := range []int64{0, 99} {
			if err := winStream.Send(&architev1.ClientEvent{
				Event: &architev1.ClientEvent_SubscribeRun{
					SubscribeRun: &architev1.SubscribeRunRequest{
						RunId:       prunedResp.GetRunId(),
						AfterRunSeq: badSeq,
					},
				},
			}); err != nil {
				t.Fatalf("SubscribeRun(pruned seq=%d): %v", badSeq, err)
			}
			ev, err := winStream.Recv()
			if err != nil {
				t.Fatalf("Recv(pruned error seq=%d): %v", badSeq, err)
			}
			subErr := ev.GetSubscriptionError()
			if subErr == nil || subErr.GetRunId() != prunedResp.GetRunId() {
				t.Fatalf("expected SubscriptionError for %s, got %+v", prunedResp.GetRunId(), ev)
			}
			info, extractErr := architeerr.FromStatusProto(subErr.GetStatus())
			if extractErr != nil || info.Reason != architeerr.ReasonResumeOutOfWindow {
				t.Fatalf("FromStatusProto = (%+v, %v), want %s", info, extractErr, architeerr.ReasonResumeOutOfWindow)
			}
			if info.Metadata[architeerr.MetadataOldestSeq] != "2" || info.Metadata[architeerr.MetadataNewestSeq] != "2" {
				t.Fatalf("unexpected window metadata: %v", info.Metadata)
			}
		}

		// Healthy subscription on same stream must still receive live CancelRun event.
		if _, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
			IdempotencyKey: "stream-healthy-cancel",
			RunId:          healthyResp.GetRunId(),
			Reason:         "still alive",
		}); err != nil {
			t.Fatalf("CancelRun(healthy): %v", err)
		}
		healthyEv, err := winStream.Recv()
		if err != nil {
			t.Fatalf("Recv(healthy cancel): %v", err)
		}
		if healthyEv.GetRunId() != healthyResp.GetRunId() || healthyEv.GetRunState().GetState() != architev1.RunState_RUN_STATE_CANCELLED {
			t.Fatalf("expected healthy CANCELLED event, got %+v", healthyEv)
		}
		_ = winStream.CloseSend()
		for {
			if _, err := winStream.Recv(); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatalf("winStream drain: %v", err)
			}
		}
	})

	t.Run("slow_subscriber_gets_resync_without_blocking_fast_stream", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()

		slowTargetResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: "stream-slow-target",
			ScopeId:        "scope-slow",
			Objective:      "slow subscriber isolation",
		})
		if err != nil {
			t.Fatalf("StartRun(slowTarget): %v", err)
		}
		slowRunID, err := identity.ParseBinaryUUID(slowTargetResp.GetRunId())
		if err != nil {
			t.Fatal(err)
		}

		slowStream, err := env.client.SessionStream(ctx)
		if err != nil {
			t.Fatalf("SessionStream(slow): %v", err)
		}
		fastStream, err := env.client.SessionStream(ctx)
		if err != nil {
			t.Fatalf("SessionStream(fast): %v", err)
		}
		for _, strm := range []architev1.ArchiteuthisService_SessionStreamClient{slowStream, fastStream} {
			if err := strm.Send(&architev1.ClientEvent{
				Event: &architev1.ClientEvent_SubscribeRun{
					SubscribeRun: &architev1.SubscribeRunRequest{
						RunId:       slowRunID.String(),
						AfterRunSeq: 1,
					},
				},
			}); err != nil {
				t.Fatalf("SubscribeRun(slow/fast): %v", err)
			}
			if cu, err := strm.Recv(); err != nil || cu.GetReplayCaughtUp() == nil {
				t.Fatalf("expected ReplayCaughtUp, got (%+v, %v)", cu, err)
			}
		}

		fastCh := make(chan int64, 64)
		fastErrCh := make(chan error, 1)
		go func() {
			for {
				ev, err := fastStream.Recv()
				if err != nil {
					fastErrCh <- err
					return
				}
				// A SubscriptionError on the fast stream would be a subscriber-
				// isolation failure (the whole point of this test). Surface it
				// immediately instead of letting GetRunSeq() == 0 be counted
				// as a normal event.
				if subErr := ev.GetSubscriptionError(); subErr != nil {
					fastErrCh <- fmt.Errorf("fastStream received unexpected SubscriptionError: %+v", subErr)
					return
				}
				fastCh <- ev.GetRunSeq()
			}
		}()

		// Stop reading slowStream while publishing 400 x 4KB events in 16-event batches to fastStream.
		largeReason := strings.Repeat("x", 4096)
		const batchSize = 16
		const numBatches = 25
		seq := int64(2)
		for b := 0; b < numBatches; b++ {
			for i := 0; i < batchSize; i++ {
				eid, err := identity.NewUUIDv7At(env.now())
				if err != nil {
					t.Fatal(err)
				}
				raw, err := proto.Marshal(&architev1.ServerEvent{
					RunId:            slowRunID.String(),
					EventId:          eid.String(),
					RunSeq:           seq,
					OccurredAtUnixUs: env.now().UnixMicro(),
					Event: &architev1.ServerEvent_RunState{
						RunState: &architev1.RunStateChangedEvent{
							State:         architev1.RunState_RUN_STATE_RUNNING,
							PreviousState: architev1.RunState_RUN_STATE_QUEUED,
							Reason:        largeReason,
						},
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				if err := env.bus.Publish(ports.Event{
					EventID:      eid,
					TenantID:     identity.SoloLocalTenantUUID,
					RunID:        slowRunID,
					RunSeq:       seq,
					EventType:    "run.state_changed",
					OccurredAtUs: env.now().UnixMicro(),
					Payload:      raw,
				}); err != nil {
					t.Fatalf("bus.Publish(seq=%d): %v", seq, err)
				}
				seq++
			}
			for i := 0; i < batchSize; i++ {
				select {
				case <-fastCh:
				case fErr := <-fastErrCh:
					t.Fatalf("fastStream exited unexpectedly: %v", fErr)
				case <-ctx.Done():
					t.Fatalf("fastStream blocked by slowStream at batch %d", b)
				}
			}
		}

		// Resume reading slowStream: queued events may precede ERROR_CODE_RESYNC_REQUIRED, which must arrive without gap.
		sawResync := false
		for !sawResync {
			ev, err := slowStream.Recv()
			if err != nil {
				t.Fatalf("slowStream.Recv before RESYNC_REQUIRED: %v", err)
			}
			if subErr := ev.GetSubscriptionError(); subErr != nil {
				info, extractErr := architeerr.FromStatusProto(subErr.GetStatus())
				if extractErr != nil {
					t.Fatalf("FromStatusProto(slowStream): %v", extractErr)
				}
				if info.Reason != architeerr.ReasonResyncRequired {
					t.Fatalf("slowStream error reason = %s, want %s", info.Reason, architeerr.ReasonResyncRequired)
				}
				sawResync = true
			}
		}

		_ = slowStream.CloseSend()
		_ = fastStream.CloseSend()
		for {
			if _, err := slowStream.Recv(); errors.Is(err, io.EOF) {
				break
			} else if err != nil {
				t.Fatalf("slowStream drain: %v", err)
			}
		}
		select {
		case err := <-fastErrCh:
			if !errors.Is(err, io.EOF) {
				t.Fatalf("fastStream exit = %v, want io.EOF", err)
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for fastStream close")
		}
	})
}
