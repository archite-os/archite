package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/adapters/eventbus"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	defaultStreamOutBuffer = 128
	maxStreamCtrlQueue     = 4096
)

type replayReader interface {
	ReplayAfter(ctx context.Context, params ports.ReplayAfterParams) ([]ports.Event, error)
}

type runSubState struct {
	runID  identity.BinaryUUID
	cancel context.CancelFunc
	busSub *eventbus.Subscription
	doneCh chan struct{}
}

func (s *architeuthisServer) SessionStream(stream grpc.BidiStreamingServer[architev1.ClientEvent, architev1.ServerEvent]) error {
	if s.runStore == nil {
		return status.Error(codes.Internal, "run control store is not configured")
	}
	rr, ok := s.runStore.(replayReader)
	if !ok || rr == nil {
		return status.Error(codes.Internal, "replay store is not configured")
	}
	if s.eventBus == nil {
		return status.Error(codes.Internal, "event bus is not configured")
	}

	principal, err := extractPrincipal(stream.Context())
	if err != nil {
		return err
	}

	streamCtx, streamCancel := context.WithCancel(stream.Context())
	defer streamCancel()

	// Separate parent ctx for per-run forwarders lets io.EOF cancel subs while writer drains outCh.
	subsCtx, subsCancel := context.WithCancel(streamCtx)
	defer subsCancel()

	outCh := make(chan *architev1.ServerEvent, defaultStreamOutBuffer)

	var ctrlMu sync.Mutex
	var ctrlQueue []func()
	var ctrlClosed bool
	ctrlNotify := make(chan struct{}, 1)

	var errMu sync.Mutex
	var sendErr error
	var ctrlOverflowErr error
	setSendErr := func(e error) {
		errMu.Lock()
		if sendErr == nil {
			sendErr = e
		}
		errMu.Unlock()
	}
	setCtrlOverflowErr := func(e error) {
		errMu.Lock()
		if ctrlOverflowErr == nil {
			ctrlOverflowErr = e
		}
		errMu.Unlock()
	}
	getFatalErr := func() (error, error) {
		errMu.Lock()
		defer errMu.Unlock()
		return sendErr, ctrlOverflowErr
	}

	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for {
			select {
			case <-streamCtx.Done():
				return
			case ev, open := <-outCh:
				if !open {
					return
				}
				if ev == nil {
					continue
				}
				if err := stream.Send(ev); err != nil {
					setSendErr(err)
					streamCancel()
					return
				}
			}
		}
	}()

	// Dedicated serialized worker keeps Recv() free of blocking ReplayAfter/outCh sends while preserving control order.
	var ctrlWG sync.WaitGroup
	ctrlWG.Add(1)
	go func() {
		defer ctrlWG.Done()
		for {
			ctrlMu.Lock()
			var fn func()
			hasItem := len(ctrlQueue) > 0
			if hasItem {
				fn = ctrlQueue[0]
				ctrlQueue[0] = nil
				ctrlQueue = ctrlQueue[1:]
				if len(ctrlQueue) == 0 {
					ctrlQueue = nil
				}
			}
			closed := ctrlClosed
			ctrlMu.Unlock()

			if hasItem {
				if streamCtx.Err() != nil {
					return
				}
				if fn != nil {
					fn()
				}
				continue
			}
			if closed {
				return
			}
			select {
			case <-streamCtx.Done():
				return
			case <-ctrlNotify:
			}
		}
	}()

	enqueueCtrl := func(fn func()) {
		ctrlMu.Lock()
		if ctrlClosed || streamCtx.Err() != nil {
			ctrlMu.Unlock()
			return
		}
		if len(ctrlQueue) >= maxStreamCtrlQueue {
			ctrlMu.Unlock()
			setCtrlOverflowErr(status.Error(codes.ResourceExhausted, "stream control buffer overflow"))
			streamCancel()
			return
		}
		ctrlQueue = append(ctrlQueue, fn)
		ctrlMu.Unlock()
		select {
		case ctrlNotify <- struct{}{}:
		default:
		}
	}
	enqueueCtrlError := func(runID string, err error) {
		enqueueCtrl(func() {
			emitControlError(streamCtx, outCh, runID, err)
		})
	}

	var subsMu sync.Mutex
	subs := make(map[identity.BinaryUUID]*runSubState)
	var subsWG sync.WaitGroup

	var recvErr error
	for streamCtx.Err() == nil {
		req, err := stream.Recv()
		if err != nil {
			recvErr = err
			break
		}
		if streamCtx.Err() != nil {
			break
		}

		switch ev := req.GetEvent().(type) {
		case *architev1.ClientEvent_SubscribeRun:
			s.handleSubscribeRun(subsCtx, principal, rr, ev.SubscribeRun, outCh, &subsMu, subs, &subsWG, enqueueCtrlError)
		case *architev1.ClientEvent_UnsubscribeRun:
			handleUnsubscribeRun(ev.UnsubscribeRun, &subsMu, subs, enqueueCtrlError)
		case *architev1.ClientEvent_SubmitPrompt:
			submitReq := ev.SubmitPrompt
			enqueueCtrl(func() {
				s.handleSubmitPrompt(streamCtx, principal, rr, submitReq, outCh)
			})
		default:
			enqueueCtrlError("", status.Error(codes.InvalidArgument, "client event must not be empty"))
		}
	}

	eofClose := errors.Is(recvErr, io.EOF) && streamCtx.Err() == nil
	if !eofClose {
		streamCancel()
	}
	ctrlMu.Lock()
	ctrlClosed = true
	ctrlMu.Unlock()
	select {
	case ctrlNotify <- struct{}{}:
	default:
	}
	subsCancel()

	subsMu.Lock()
	active := make([]*runSubState, 0, len(subs))
	for _, st := range subs {
		active = append(active, st)
	}
	clear(subs)
	subsMu.Unlock()

	for _, st := range active {
		st.cancel()
		st.busSub.Close()
	}
	ctrlWG.Wait()
	subsWG.Wait()
	close(outCh)
	writerWG.Wait()

	sErr, cErr := getFatalErr()
	if sErr != nil {
		return sErr
	}
	if cErr != nil {
		return cErr
	}
	if eofClose {
		return nil
	}
	return recvErr
}

func (s *architeuthisServer) handleSubscribeRun(
	subsCtx context.Context,
	principal identity.Principal,
	rr replayReader,
	req *architev1.SubscribeRunRequest,
	outCh chan<- *architev1.ServerEvent,
	subsMu *sync.Mutex,
	subs map[identity.BinaryUUID]*runSubState,
	subsWG *sync.WaitGroup,
	enqueueCtrlError func(runID string, err error),
) {
	if req == nil {
		enqueueCtrlError("", status.Error(codes.InvalidArgument, "subscribe_run must not be nil"))
		return
	}
	runID, err := identity.ParseBinaryUUID(req.GetRunId())
	if err != nil {
		enqueueCtrlError(req.GetRunId(), status.Error(codes.InvalidArgument, "invalid run_id"))
		return
	}
	if req.GetAfterRunSeq() < 0 {
		enqueueCtrlError(runID.String(), status.Error(codes.InvalidArgument, "after_run_seq must be >= 0"))
		return
	}

	if _, err := s.runStore.GetRunReplayBounds(subsCtx, principal.TenantID, runID); err != nil {
		if subsCtx.Err() != nil {
			return
		}
		enqueueCtrlError(runID.String(), mapRunStoreError(err))
		return
	}

	removeAndWaitSub(subsMu, subs, runID)

	// Attach live bus synchronously before spawning forwarder to guarantee zero replay-to-live gap.
	busSub, err := s.eventBus.SubscribeRun(principal.TenantID, runID)
	if err != nil {
		enqueueCtrlError(runID.String(), status.Errorf(codes.Unavailable, "subscribe run bus: %v", err))
		return
	}

	subCtx, subCancel := context.WithCancel(subsCtx)
	state := &runSubState{
		runID:  runID,
		cancel: subCancel,
		busSub: busSub,
		doneCh: make(chan struct{}),
	}

	subsMu.Lock()
	if subsCtx.Err() != nil {
		subsMu.Unlock()
		subCancel()
		busSub.Close()
		return
	}
	subs[runID] = state
	subsMu.Unlock()

	subsWG.Add(1)
	go func() {
		defer subsWG.Done()
		s.runSubscription(subCtx, state, principal.TenantID, req.GetAfterRunSeq(), outCh, subsMu, subs, rr)
	}()
}

func handleUnsubscribeRun(
	req *architev1.UnsubscribeRunRequest,
	subsMu *sync.Mutex,
	subs map[identity.BinaryUUID]*runSubState,
	enqueueCtrlError func(runID string, err error),
) {
	if req == nil {
		enqueueCtrlError("", status.Error(codes.InvalidArgument, "unsubscribe_run must not be nil"))
		return
	}
	runID, err := identity.ParseBinaryUUID(req.GetRunId())
	if err != nil {
		enqueueCtrlError(req.GetRunId(), status.Error(codes.InvalidArgument, "invalid run_id"))
		return
	}
	removeAndWaitSub(subsMu, subs, runID)
}

func (s *architeuthisServer) handleSubmitPrompt(
	ctx context.Context,
	principal identity.Principal,
	rr replayReader,
	req *architev1.StartRunRequest,
	outCh chan<- *architev1.ServerEvent,
) {
	resp, err := s.StartRun(ctx, req)
	if err != nil {
		emitControlError(ctx, outCh, "", err)
		return
	}

	runID, parseErr := identity.ParseBinaryUUID(resp.GetRunId())
	if parseErr != nil {
		emitControlError(ctx, outCh, resp.GetRunId(), status.Errorf(codes.Internal, "invalid created run_id: %v", parseErr))
		return
	}

	replayed, repErr := rr.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    principal.TenantID,
		RunID:       runID,
		AfterRunSeq: 0,
		Limit:       1,
	})
	if repErr == nil && len(replayed) > 0 {
		if pbEv, decErr := decodeServerEvent(replayed[0]); decErr == nil {
			sendStreamEvent(ctx, outCh, pbEv)
			return
		}
	}

	occurredAtUs := s.now().UTC().UnixMicro()
	if summary, sumErr := s.runStore.GetRunSummary(ctx, principal.TenantID, runID); sumErr == nil {
		occurredAtUs = summary.CreatedAtUs
	}
	var eventIDStr string
	if eid, idErr := identity.NewUUIDv7At(time.UnixMicro(occurredAtUs).UTC()); idErr == nil {
		eventIDStr = eid.String()
	}
	sendStreamEvent(ctx, outCh, &architev1.ServerEvent{
		RunId:            resp.GetRunId(),
		EventId:          eventIDStr,
		RunSeq:           resp.GetCreatedAtRunSeq(),
		OccurredAtUnixUs: occurredAtUs,
		Event: &architev1.ServerEvent_RunState{
			RunState: &architev1.RunStateChangedEvent{
				State:         resp.GetState(),
				PreviousState: architev1.RunState_RUN_STATE_UNSPECIFIED,
			},
		},
	})
}

func (s *architeuthisServer) runSubscription(
	subCtx context.Context,
	state *runSubState,
	tenantID identity.TenantID,
	afterRunSeq int64,
	outCh chan<- *architev1.ServerEvent,
	subsMu *sync.Mutex,
	subs map[identity.BinaryUUID]*runSubState,
	rr replayReader,
) {
	defer close(state.doneCh)
	defer state.cancel()

	bounds, err := s.runStore.GetRunReplayBounds(subCtx, tenantID, state.runID)
	if err != nil {
		if subCtx.Err() != nil {
			return
		}
		selfRemoveSub(subsMu, subs, state)
		emitControlError(subCtx, outCh, state.runID.String(), mapRunStoreError(err))
		return
	}
	if afterRunSeq < bounds.MinRetainedRunSeq-1 || afterRunSeq > bounds.NextRunSeq-1 {
		selfRemoveSub(subsMu, subs, state)
		emitResumeOutOfWindow(subCtx, outCh, state.runID, bounds)
		return
	}

	cursor := afterRunSeq
	lastReplayedSeq := int64(0)
	replayedAny := false

	for {
		if subCtx.Err() != nil {
			return
		}
		batch, err := rr.ReplayAfter(subCtx, ports.ReplayAfterParams{
			TenantID:    tenantID,
			RunID:       state.runID,
			AfterRunSeq: cursor,
			Limit:       ports.MaxReplayLimit,
		})
		if err != nil {
			if subCtx.Err() != nil {
				return
			}
			if errors.Is(err, ports.ErrResyncRequired) {
				latestBounds, bErr := s.runStore.GetRunReplayBounds(subCtx, tenantID, state.runID)
				if bErr == nil {
					bounds = latestBounds
				}
				selfRemoveSub(subsMu, subs, state)
				emitResumeOutOfWindow(subCtx, outCh, state.runID, bounds)
				return
			}
			selfRemoveSub(subsMu, subs, state)
			emitControlError(subCtx, outCh, state.runID.String(), mapRunStoreError(err))
			return
		}

		for _, ev := range batch {
			pbEv, decErr := decodeServerEvent(ev)
			if decErr != nil {
				selfRemoveSub(subsMu, subs, state)
				emitControlError(subCtx, outCh, state.runID.String(), status.Errorf(codes.Internal, "decode replay event: %v", decErr))
				return
			}
			if !sendStreamEvent(subCtx, outCh, pbEv) {
				return
			}
			cursor = ev.RunSeq
			lastReplayedSeq = ev.RunSeq
			replayedAny = true
		}

		if len(batch) < ports.MaxReplayLimit {
			break
		}
	}

	throughRunSeq := afterRunSeq
	if replayedAny {
		throughRunSeq = lastReplayedSeq
	}
	if !sendStreamEvent(subCtx, outCh, &architev1.ServerEvent{
		RunId:  state.runID.String(),
		RunSeq: throughRunSeq,
		Event: &architev1.ServerEvent_ReplayCaughtUp{
			ReplayCaughtUp: &architev1.ReplayCaughtUpEvent{
				ThroughRunSeq: throughRunSeq,
			},
		},
	}) {
		return
	}

	lastSentSeq := throughRunSeq
	for {
		if subCtx.Err() != nil {
			return
		}
		// Check resync before Events() so gapped live events never precede RESYNC_REQUIRED.
		if state.busSub.ResyncRequired() {
			handleBusResync(subCtx, outCh, subsMu, subs, state)
			return
		}
		select {
		case <-subCtx.Done():
			return
		case _, ok := <-state.busSub.Resync():
			if !ok {
				return
			}
			handleBusResync(subCtx, outCh, subsMu, subs, state)
			return
		default:
		}

		select {
		case <-subCtx.Done():
			return
		case _, ok := <-state.busSub.Resync():
			if !ok {
				return
			}
			handleBusResync(subCtx, outCh, subsMu, subs, state)
			return
		case ev, ok := <-state.busSub.Events():
			if !ok {
				return
			}
			if state.busSub.ResyncRequired() {
				handleBusResync(subCtx, outCh, subsMu, subs, state)
				return
			}
			if ev.RunSeq <= lastSentSeq {
				continue
			}
			pbEv, decErr := decodeServerEvent(ev)
			if decErr != nil {
				selfRemoveSub(subsMu, subs, state)
				emitControlError(subCtx, outCh, state.runID.String(), status.Errorf(codes.Internal, "decode live event: %v", decErr))
				return
			}
			lastSentSeq = ev.RunSeq
			if !sendStreamEvent(subCtx, outCh, pbEv) {
				return
			}
		}
	}
}

func removeAndWaitSub(
	subsMu *sync.Mutex,
	subs map[identity.BinaryUUID]*runSubState,
	runID identity.BinaryUUID,
) {
	subsMu.Lock()
	prev, ok := subs[runID]
	if ok {
		delete(subs, runID)
	}
	subsMu.Unlock()
	if ok {
		prev.cancel()
		prev.busSub.Close()
		<-prev.doneCh
	}
}

func selfRemoveSub(
	subsMu *sync.Mutex,
	subs map[identity.BinaryUUID]*runSubState,
	state *runSubState,
) {
	subsMu.Lock()
	if cur, ok := subs[state.runID]; ok && cur == state {
		delete(subs, state.runID)
	}
	subsMu.Unlock()
	state.busSub.Close()
}

func handleBusResync(
	subCtx context.Context,
	outCh chan<- *architev1.ServerEvent,
	subsMu *sync.Mutex,
	subs map[identity.BinaryUUID]*runSubState,
	state *runSubState,
) {
	selfRemoveSub(subsMu, subs, state)
	emitControlError(subCtx, outCh, state.runID.String(), architeerr.ResyncRequiredError("event stream buffer overflow; resync required"))
}

func emitResumeOutOfWindow(
	ctx context.Context,
	outCh chan<- *architev1.ServerEvent,
	runID identity.BinaryUUID,
	bounds ports.RunReplayBounds,
) {
	oldest := bounds.MinRetainedRunSeq
	if oldest < 1 {
		oldest = 1
	}
	var stErr error
	if bounds.NextRunSeq > 1 {
		stErr = architeerr.ResumeOutOfWindowError("", oldest, bounds.NextRunSeq-1)
	} else {
		var pErr error
		sp, pErr := architeerr.NewStatusProto(
			architeerr.ReasonResumeOutOfWindow,
			"requested resume sequence is outside replay window",
			map[string]string{architeerr.MetadataOldestSeq: strconv.FormatInt(oldest, 10)},
		)
		if pErr == nil {
			emitStatusProtoError(ctx, outCh, runID.String(), sp)
			return
		}
		stErr = pErr
	}
	emitControlError(ctx, outCh, runID.String(), stErr)
}

func emitControlError(ctx context.Context, outCh chan<- *architev1.ServerEvent, runID string, err error) {
	emitStatusProtoError(ctx, outCh, runID, statusProtoFromError(err))
}

func emitStatusProtoError(ctx context.Context, outCh chan<- *architev1.ServerEvent, runID string, sp *statuspb.Status) {
	sendStreamEvent(ctx, outCh, &architev1.ServerEvent{
		RunId: runID,
		Event: &architev1.ServerEvent_SubscriptionError{
			SubscriptionError: &architev1.SubscriptionErrorEvent{
				RunId:  runID,
				Status: sp,
			},
		},
	})
}

func sendStreamEvent(ctx context.Context, outCh chan<- *architev1.ServerEvent, ev *architev1.ServerEvent) bool {
	select {
	case <-ctx.Done():
		return false
	case outCh <- ev:
		return true
	}
}

func decodeServerEvent(ev ports.Event) (*architev1.ServerEvent, error) {
	var pb architev1.ServerEvent
	if len(ev.Payload) > 0 {
		if err := proto.Unmarshal(ev.Payload, &pb); err != nil {
			return nil, fmt.Errorf("unmarshal server event: %w", err)
		}
	}
	pb.RunId = ev.RunID.String()
	pb.EventId = ev.EventID.String()
	pb.RunSeq = ev.RunSeq
	pb.OccurredAtUnixUs = ev.OccurredAtUs
	return &pb, nil
}

func statusProtoFromError(err error) *statuspb.Status {
	if err == nil {
		return nil
	}
	if st, ok := status.FromError(err); ok {
		return st.Proto()
	}
	return status.New(codes.Internal, err.Error()).Proto()
}
