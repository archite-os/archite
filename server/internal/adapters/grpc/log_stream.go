package grpcserver

import (
	"context"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/adapters/eventbus"
	"github.com/archite-os/archite/server/internal/config"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	logOpenStreamBatchSize = 500
	logFollowPollInterval  = 50 * time.Millisecond
)

func (s *architeuthisServer) StreamRunLogs(
	req *architev1.StreamRunLogsRequest,
	stream grpc.ServerStreamingServer[architev1.RunLogChunk],
) error {
	if s.runStore == nil {
		return status.Error(codes.Internal, "run control store is not configured")
	}
	if s.logStore == nil {
		return status.Error(codes.Internal, "log store is not configured")
	}

	ctx := stream.Context()
	principal, err := extractPrincipal(ctx)
	if err != nil {
		return err
	}
	if req == nil {
		return status.Error(codes.InvalidArgument, "request must not be nil")
	}

	runID, err := identity.ParseBinaryUUID(req.GetRunId())
	if err != nil {
		return status.Error(codes.InvalidArgument, "invalid run_id")
	}

	var nodeFilter *identity.BinaryUUID
	if rawNodeID := req.GetNodeId(); rawNodeID != "" {
		parsedNode, parseErr := identity.ParseBinaryUUID(rawNodeID)
		if parseErr != nil {
			return status.Error(codes.InvalidArgument, "invalid node_id")
		}
		nodeFilter = &parsedNode
	}

	var attemptFilter *identity.BinaryUUID
	if rawAttemptID := req.GetAttemptId(); rawAttemptID != "" {
		parsedAttempt, parseErr := identity.ParseBinaryUUID(rawAttemptID)
		if parseErr != nil {
			return status.Error(codes.InvalidArgument, "invalid attempt_id")
		}
		attemptFilter = &parsedAttempt
	}

	if req.GetAfterRunSeq() < 0 {
		return status.Error(codes.InvalidArgument, "after_run_seq must be >= 0")
	}
	if req.GetAfterLogSeq() < 0 {
		return status.Error(codes.InvalidArgument, "after_log_seq must be >= 0")
	}

	follow := req.GetFollow()
	var logSub ports.LogSubscription
	var busSub *eventbus.Subscription
	defer func() {
		if logSub != nil {
			logSub.Close()
		}
		if busSub != nil {
			busSub.Close()
		}
	}()

	// Attach live subscriptions before reading summary/replay/chunks so zero tail logs or terminal transitions are missed.
	if follow {
		logSub, err = s.logStore.Subscribe(principal.TenantID, runID)
		if err != nil {
			return status.Errorf(codes.Unavailable, "subscribe run logs: %v", err)
		}
		if s.eventBus != nil {
			busSub, err = s.eventBus.SubscribeRun(principal.TenantID, runID)
			if err != nil {
				return status.Errorf(codes.Unavailable, "subscribe run events: %v", err)
			}
		}
	}

	summary, err := s.runStore.GetRunSummary(ctx, principal.TenantID, runID)
	if err != nil {
		return mapRunStoreError(err)
	}
	bounds, err := s.runStore.GetRunReplayBounds(ctx, principal.TenantID, runID)
	if err != nil {
		return mapRunStoreError(err)
	}
	if req.GetAfterRunSeq() > 0 && req.GetAfterRunSeq() < bounds.MinRetainedRunSeq-1 {
		return architeerr.ResyncRequiredError("requested after_run_seq outside replay window")
	}

	lastSentLogSeq := req.GetAfterLogSeq()
	if err := s.sendStoredChunks(ctx, stream, principal.TenantID, runID, nodeFilter, attemptFilter, &lastSentLogSeq); err != nil {
		return err
	}

	if !follow {
		return s.sendLogChunkWithTimeout(stream, &architev1.RunLogChunk{
			RunId: runID.String(),
			Eof:   true,
		})
	}

	if isTerminalRunState(summary.State) {
		return s.drainAndSendEOF(ctx, stream, principal.TenantID, runID, nodeFilter, attemptFilter, logSub, &lastSentLogSeq)
	}

	var pollTicker *time.Ticker
	var pollCh <-chan time.Time
	ensurePoll := func() {
		if pollTicker == nil {
			pollTicker = time.NewTicker(logFollowPollInterval)
			pollCh = pollTicker.C
		}
	}
	defer func() {
		if pollTicker != nil {
			pollTicker.Stop()
		}
	}()
	if busSub == nil {
		ensurePoll()
	}

	for {
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		if busSub != nil && busSub.ResyncRequired() {
			busSub.Close()
			busSub = nil
			if s.eventBus != nil {
				if nextSub, subErr := s.eventBus.SubscribeRun(principal.TenantID, runID); subErr == nil {
					busSub = nextSub
				} else {
					ensurePoll()
				}
			} else {
				ensurePoll()
			}
			curSummary, sumErr := s.runStore.GetRunSummary(ctx, principal.TenantID, runID)
			if sumErr != nil {
				return mapRunStoreError(sumErr)
			}
			if isTerminalRunState(curSummary.State) {
				return s.drainAndSendEOF(ctx, stream, principal.TenantID, runID, nodeFilter, attemptFilter, logSub, &lastSentLogSeq)
			}
		}

		var busEvents <-chan ports.Event
		var busResync <-chan struct{}
		if busSub != nil {
			busEvents = busSub.Events()
			busResync = busSub.Resync()
		}

		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()

		case _, ok := <-logSub.Resync():
			if !ok {
				curSummary, sumErr := s.runStore.GetRunSummary(ctx, principal.TenantID, runID)
				if sumErr != nil {
					return mapRunStoreError(sumErr)
				}
				if isTerminalRunState(curSummary.State) {
					return s.drainAndSendEOF(ctx, stream, principal.TenantID, runID, nodeFilter, attemptFilter, nil, &lastSentLogSeq)
				}
				return status.Error(codes.Unavailable, "log subscription closed")
			}
			logSub.Close()
			logSub, err = s.logStore.Subscribe(principal.TenantID, runID)
			if err != nil {
				return status.Errorf(codes.Unavailable, "resubscribe run logs: %v", err)
			}
			if err := s.sendStoredChunks(ctx, stream, principal.TenantID, runID, nodeFilter, attemptFilter, &lastSentLogSeq); err != nil {
				return err
			}

		case chunk, ok := <-logSub.Chunks():
			if !ok {
				curSummary, sumErr := s.runStore.GetRunSummary(ctx, principal.TenantID, runID)
				if sumErr != nil {
					return mapRunStoreError(sumErr)
				}
				if isTerminalRunState(curSummary.State) {
					return s.drainAndSendEOF(ctx, stream, principal.TenantID, runID, nodeFilter, attemptFilter, nil, &lastSentLogSeq)
				}
				return status.Error(codes.Unavailable, "log subscription closed")
			}
			if err := s.emitLiveLogChunk(stream, nodeFilter, attemptFilter, chunk, &lastSentLogSeq); err != nil {
				return err
			}

		case _, ok := <-busResync:
			busSub.Close()
			busSub = nil
			if ok && s.eventBus != nil {
				if nextSub, subErr := s.eventBus.SubscribeRun(principal.TenantID, runID); subErr == nil {
					busSub = nextSub
				} else {
					ensurePoll()
				}
			} else {
				ensurePoll()
			}
			curSummary, sumErr := s.runStore.GetRunSummary(ctx, principal.TenantID, runID)
			if sumErr != nil {
				return mapRunStoreError(sumErr)
			}
			if isTerminalRunState(curSummary.State) {
				return s.drainAndSendEOF(ctx, stream, principal.TenantID, runID, nodeFilter, attemptFilter, logSub, &lastSentLogSeq)
			}

		case ev, ok := <-busEvents:
			if !ok {
				busSub.Close()
				busSub = nil
				ensurePoll()
				curSummary, sumErr := s.runStore.GetRunSummary(ctx, principal.TenantID, runID)
				if sumErr != nil {
					return mapRunStoreError(sumErr)
				}
				if isTerminalRunState(curSummary.State) {
					return s.drainAndSendEOF(ctx, stream, principal.TenantID, runID, nodeFilter, attemptFilter, logSub, &lastSentLogSeq)
				}
				continue
			}
			if isTerminalServerEvent(ev) {
				return s.drainAndSendEOF(ctx, stream, principal.TenantID, runID, nodeFilter, attemptFilter, logSub, &lastSentLogSeq)
			}
			if ev.EventType == "run.state_changed" || len(ev.Payload) == 0 {
				curSummary, sumErr := s.runStore.GetRunSummary(ctx, principal.TenantID, runID)
				if sumErr != nil {
					return mapRunStoreError(sumErr)
				}
				if isTerminalRunState(curSummary.State) {
					return s.drainAndSendEOF(ctx, stream, principal.TenantID, runID, nodeFilter, attemptFilter, logSub, &lastSentLogSeq)
				}
			}

		case <-pollCh:
			curSummary, sumErr := s.runStore.GetRunSummary(ctx, principal.TenantID, runID)
			if sumErr != nil {
				return mapRunStoreError(sumErr)
			}
			if isTerminalRunState(curSummary.State) {
				return s.drainAndSendEOF(ctx, stream, principal.TenantID, runID, nodeFilter, attemptFilter, logSub, &lastSentLogSeq)
			}
		}
	}
}

func (s *architeuthisServer) sendStoredChunks(
	ctx context.Context,
	stream grpc.ServerStreamingServer[architev1.RunLogChunk],
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
	nodeFilter, attemptFilter *identity.BinaryUUID,
	lastSentLogSeq *int64,
) error {
	for {
		chunks, err := s.logStore.OpenStream(ctx, ports.LogFilter{
			TenantID:    tenantID,
			RunID:       runID,
			NodeID:      nodeFilter,
			AttemptID:   attemptFilter,
			AfterLogSeq: *lastSentLogSeq,
			Limit:       logOpenStreamBatchSize,
		})
		if err != nil {
			return mapRunStoreError(err)
		}
		advanced := false
		for _, chunk := range chunks {
			if chunk.LogSeq <= *lastSentLogSeq {
				continue
			}
			if err := s.emitLogChunk(stream, chunk); err != nil {
				return err
			}
			*lastSentLogSeq = chunk.LogSeq
			advanced = true
		}
		if len(chunks) < logOpenStreamBatchSize || !advanced {
			return nil
		}
	}
}

func (s *architeuthisServer) emitLiveLogChunk(
	stream grpc.ServerStreamingServer[architev1.RunLogChunk],
	nodeFilter, attemptFilter *identity.BinaryUUID,
	chunk ports.LogChunk,
	lastSentLogSeq *int64,
) error {
	if nodeFilter != nil && chunk.NodeID != *nodeFilter {
		return nil
	}
	if attemptFilter != nil && chunk.AttemptID != *attemptFilter {
		return nil
	}
	if chunk.LogSeq <= *lastSentLogSeq {
		return nil
	}
	if err := s.emitLogChunk(stream, chunk); err != nil {
		return err
	}
	*lastSentLogSeq = chunk.LogSeq
	return nil
}

func (s *architeuthisServer) emitLogChunk(
	stream grpc.ServerStreamingServer[architev1.RunLogChunk],
	chunk ports.LogChunk,
) error {
	if !chunk.Stream.Valid() {
		return status.Errorf(codes.Internal, "invalid log chunk stream %q", chunk.Stream)
	}
	data := obs.ScrubBytes(chunk.Data)
	for len(data) > 0 {
		end := min(len(data), ports.MaxLogChunkBytes)
		msg := &architev1.RunLogChunk{
			RunId:     chunk.RunID.String(),
			NodeId:    chunk.NodeID.String(),
			AttemptId: chunk.AttemptID.String(),
			RunSeq:    chunk.RunSeq,
			LogSeq:    chunk.LogSeq,
			Stream:    string(chunk.Stream),
			Chunk:     append([]byte(nil), data[:end]...),
		}
		if err := s.sendLogChunkWithTimeout(stream, msg); err != nil {
			return err
		}
		data = data[end:]
	}
	return nil
}

func (s *architeuthisServer) drainAndSendEOF(
	ctx context.Context,
	stream grpc.ServerStreamingServer[architev1.RunLogChunk],
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
	nodeFilter, attemptFilter *identity.BinaryUUID,
	logSub ports.LogSubscription,
	lastSentLogSeq *int64,
) error {
	if err := s.sendStoredChunks(ctx, stream, tenantID, runID, nodeFilter, attemptFilter, lastSentLogSeq); err != nil {
		return err
	}
	if logSub != nil {
		for {
			select {
			case chunk, ok := <-logSub.Chunks():
				if !ok {
					goto drained
				}
				if err := s.emitLiveLogChunk(stream, nodeFilter, attemptFilter, chunk, lastSentLogSeq); err != nil {
					return err
				}
			default:
				goto drained
			}
		}
	}
drained:
	if err := s.sendStoredChunks(ctx, stream, tenantID, runID, nodeFilter, attemptFilter, lastSentLogSeq); err != nil {
		return err
	}
	return s.sendLogChunkWithTimeout(stream, &architev1.RunLogChunk{
		RunId: runID.String(),
		Eof:   true,
	})
}

func (s *architeuthisServer) sendLogChunkWithTimeout(
	stream grpc.ServerStreamingServer[architev1.RunLogChunk],
	msg *architev1.RunLogChunk,
) error {
	timeout := s.streamSendTimeout
	if timeout <= 0 {
		timeout = config.DefaultStreamSendTimeout
	}

	sendDone := make(chan error, 1)
	go func() {
		sendDone <- stream.Send(msg)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	// Do not wait on <-sendDone after timeout: gRPC-Go cancels stream.Context() only when the RPC returns.
	select {
	case err := <-sendDone:
		return err
	case <-timer.C:
		return status.Error(codes.ResourceExhausted, "stream send timed out")
	case <-stream.Context().Done():
		return status.FromContextError(stream.Context().Err()).Err()
	}
}

func isTerminalRunState(st ports.RunState) bool {
	switch st {
	case ports.RunStateCompleted, ports.RunStateFailedTerminal, ports.RunStateCancelled:
		return true
	default:
		return false
	}
}

func isTerminalServerEvent(ev ports.Event) bool {
	if len(ev.Payload) == 0 {
		return false
	}
	var pb architev1.ServerEvent
	if err := proto.Unmarshal(ev.Payload, &pb); err != nil {
		return false
	}
	rs := pb.GetRunState()
	if rs == nil {
		return false
	}
	switch rs.GetState() {
	case architev1.RunState_RUN_STATE_COMPLETED,
		architev1.RunState_RUN_STATE_FAILED_TERMINAL,
		architev1.RunState_RUN_STATE_CANCELLED:
		return true
	default:
		return false
	}
}
