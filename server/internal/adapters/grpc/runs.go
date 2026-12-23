package grpcserver

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"math"
	"path/filepath"
	"strings"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	startRunFullMethod  = "/archite.v1.ArchiteuthisService/StartRun"
	cancelRunFullMethod = "/archite.v1.ArchiteuthisService/CancelRun"

	listRunsTokenVersion byte = 1
	listRunsTokenSize         = 1 + 8 + 16
)

func (s *architeuthisServer) StartRun(ctx context.Context, req *architev1.StartRunRequest) (*architev1.StartRunResponse, error) {
	if s.runStore == nil {
		return nil, status.Error(codes.Internal, "run control store is not configured")
	}

	effectiveTier := architev1.ExecutionTier_EXECUTION_TIER_STANDARD
	var adapterID, repoPath, baseRef string
	return ExecuteIdempotent(
		ctx,
		s.idempExec,
		startRunFullMethod,
		req.GetIdempotencyKey(),
		req,
		func() *architev1.StartRunResponse { return &architev1.StartRunResponse{} },
		func() error {
			if strings.TrimSpace(req.GetScopeId()) == "" {
				return status.Error(codes.InvalidArgument, "scope_id must not be empty")
			}
			if strings.TrimSpace(req.GetObjective()) == "" {
				return status.Error(codes.InvalidArgument, "objective must not be empty")
			}
			switch req.GetRequestedTier() {
			case architev1.ExecutionTier_EXECUTION_TIER_UNSPECIFIED, architev1.ExecutionTier_EXECUTION_TIER_STANDARD:
				effectiveTier = architev1.ExecutionTier_EXECUTION_TIER_STANDARD
			default:
				return status.Error(codes.InvalidArgument, "unsupported requested_tier")
			}

			if req.AdapterId != nil && strings.TrimSpace(*req.AdapterId) == "" {
				return status.Error(codes.InvalidArgument, "adapter_id must not be empty when set")
			}
			if req.RepoPath != nil && strings.TrimSpace(*req.RepoPath) == "" {
				return status.Error(codes.InvalidArgument, "repo_path must not be empty when set")
			}
			if req.BaseRef != nil && strings.TrimSpace(*req.BaseRef) == "" {
				return status.Error(codes.InvalidArgument, "base_ref must not be empty when set")
			}
			if req.BaseRef != nil && (req.AdapterId == nil || req.RepoPath == nil) {
				return status.Error(codes.InvalidArgument, "base_ref requires both adapter_id and repo_path")
			}
			if (req.AdapterId != nil) != (req.RepoPath != nil) {
				return status.Error(codes.InvalidArgument, "adapter_id and repo_path must be set together")
			}
			if req.AdapterId != nil && req.RepoPath != nil {
				adapterID = strings.TrimSpace(*req.AdapterId)
				repoPath = strings.TrimSpace(*req.RepoPath)
				if !filepath.IsAbs(repoPath) || strings.ContainsRune(repoPath, 0) {
					return status.Error(codes.InvalidArgument, "repo_path must be an absolute path")
				}
				if req.BaseRef != nil {
					baseRef = strings.TrimSpace(*req.BaseRef)
				} else {
					baseRef = "HEAD"
				}
			}
			return nil
		},
		func(txCtx context.Context) (*architev1.StartRunResponse, func(), error) {
			principal, ok := identity.PrincipalFromContext(txCtx)
			if !ok {
				return nil, nil, status.Error(codes.Unauthenticated, "missing authenticated principal")
			}

			now := s.now().UTC()
			nowUs := now.UnixMicro()
			if nowUs <= 0 {
				now = time.Now().UTC()
				nowUs = now.UnixMicro()
			}

			runID, err := identity.NewUUIDv7At(now)
			if err != nil {
				return nil, nil, status.Errorf(codes.Internal, "generate run_id: %v", err)
			}
			eventID, err := identity.NewUUIDv7At(now)
			if err != nil {
				return nil, nil, status.Errorf(codes.Internal, "generate event_id: %v", err)
			}

			ev := &architev1.ServerEvent{
				RunId:            runID.String(),
				EventId:          eventID.String(),
				RunSeq:           1,
				OccurredAtUnixUs: nowUs,
				Event: &architev1.ServerEvent_RunState{
					RunState: &architev1.RunStateChangedEvent{
						State:         architev1.RunState_RUN_STATE_QUEUED,
						PreviousState: architev1.RunState_RUN_STATE_UNSPECIFIED,
					},
				},
			}
			serverEventBytes, err := proto.Marshal(ev)
			if err != nil {
				return nil, nil, status.Errorf(codes.Internal, "marshal server event: %v", err)
			}

			if _, err := s.runStore.CreateRunSummary(txCtx, ports.CreateRunSummaryParams{
				TenantID:         principal.TenantID,
				RunID:            runID,
				EventID:          eventID,
				ScopeID:          req.GetScopeId(),
				Objective:        req.GetObjective(),
				EffectiveTier:    ports.ExecutionTier(effectiveTier),
				AdapterID:        adapterID,
				RepoPath:         repoPath,
				BaseRef:          baseRef,
				OccurredAtUs:     nowUs,
				ReplayRetention:  s.replayRetention,
				MaxOutboxPending: s.maxOutboxPending,
				ServerEventBytes: serverEventBytes,
			}); err != nil {
				return nil, nil, mapRunStoreError(err)
			}

			postCommit := func() {
				s.notifyOutbox()
				if adapterID != "" && repoPath != "" && s.runDispatcher != nil {
					s.runDispatcher.Wakeup(runID)
				}
			}

			return &architev1.StartRunResponse{
				RunId:           runID.String(),
				State:           architev1.RunState_RUN_STATE_QUEUED,
				EffectiveTier:   effectiveTier,
				CreatedAtRunSeq: 1,
			}, postCommit, nil
		},
	)
}

func (s *architeuthisServer) GetRunStatus(ctx context.Context, req *architev1.GetRunStatusRequest) (*architev1.GetRunStatusResponse, error) {
	if s.runStore == nil {
		return nil, status.Error(codes.Internal, "run control store is not configured")
	}
	principal, err := extractPrincipal(ctx)
	if err != nil {
		return nil, err
	}

	runID, err := identity.ParseBinaryUUID(req.GetRunId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid run_id")
	}

	summary, err := s.runStore.GetRunSummary(ctx, principal.TenantID, runID)
	if err != nil {
		return nil, mapRunStoreError(err)
	}
	return &architev1.GetRunStatusResponse{
		Summary: toProtoRunSummary(summary),
	}, nil
}

func (s *architeuthisServer) ListRuns(ctx context.Context, req *architev1.ListRunsRequest) (*architev1.ListRunsResponse, error) {
	if s.runStore == nil {
		return nil, status.Error(codes.Internal, "run control store is not configured")
	}
	principal, err := extractPrincipal(ctx)
	if err != nil {
		return nil, err
	}

	var tierFilter *ports.ExecutionTier
	if req != nil && req.TierFilter != nil {
		tier, err := toPortExecutionTier(*req.TierFilter)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		tierFilter = &tier
	}

	rawStates := req.GetStates()
	var statesFilter []ports.RunState
	if len(rawStates) > 0 {
		statesFilter = make([]ports.RunState, len(rawStates))
		for i, st := range rawStates {
			ps, err := toPortRunState(st)
			if err != nil {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}
			statesFilter[i] = ps
		}
	}

	var cursor *ports.RunCursor
	if tok := req.GetPageToken(); tok != "" {
		c, err := decodeListRunsPageToken(tok)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid page_token")
		}
		cursor = &c
	}

	limit := int(req.GetPageSize())
	if limit <= 0 {
		limit = ports.DefaultListRunsLimit
	}
	if limit > ports.MaxListRunsLimit {
		limit = ports.MaxListRunsLimit
	}

	page, err := s.runStore.ListRunsSummary(ctx, ports.ListRunsSummaryFilter{
		TenantID: principal.TenantID,
		Tier:     tierFilter,
		ScopeID:  req.GetScopeId(),
		States:   statesFilter,
		Cursor:   cursor,
		Limit:    limit,
	})
	if err != nil {
		return nil, mapRunStoreError(err)
	}

	runs := make([]*architev1.RunSummary, len(page.Runs))
	for i, r := range page.Runs {
		runs[i] = toProtoRunSummary(r)
	}
	var nextToken string
	if page.NextCursor != nil {
		nextToken = encodeListRunsPageToken(*page.NextCursor)
	}

	return &architev1.ListRunsResponse{
		Runs:          runs,
		NextPageToken: nextToken,
	}, nil
}

func (s *architeuthisServer) CancelRun(ctx context.Context, req *architev1.CancelRunRequest) (*architev1.CancelRunResponse, error) {
	if s.runStore == nil {
		return nil, status.Error(codes.Internal, "run control store is not configured")
	}

	var runID identity.BinaryUUID
	return ExecuteIdempotent(
		ctx,
		s.idempExec,
		cancelRunFullMethod,
		req.GetIdempotencyKey(),
		req,
		func() *architev1.CancelRunResponse { return &architev1.CancelRunResponse{} },
		func() error {
			var err error
			runID, err = identity.ParseBinaryUUID(req.GetRunId())
			if err != nil {
				return status.Error(codes.InvalidArgument, "invalid run_id")
			}
			return nil
		},
		func(txCtx context.Context) (*architev1.CancelRunResponse, func(), error) {
			principal, ok := identity.PrincipalFromContext(txCtx)
			if !ok {
				return nil, nil, status.Error(codes.Unauthenticated, "missing authenticated principal")
			}

			now := s.now().UTC()
			nowUs := now.UnixMicro()
			if nowUs <= 0 {
				now = time.Now().UTC()
				nowUs = now.UnixMicro()
			}

			res, err := s.runStore.CancelRun(txCtx, ports.CancelRunParams{
				TenantID:        principal.TenantID,
				RunID:           runID,
				Reason:          req.GetReason(),
				OccurredAtUs:    nowUs,
				ReplayRetention: s.replayRetention,
				BuildEvent: func(runSeq int64, prevState ports.RunState) (identity.BinaryUUID, []byte, error) {
					eventID, idErr := identity.NewUUIDv7At(now)
					if idErr != nil {
						return identity.BinaryUUID{}, nil, idErr
					}
					ev := &architev1.ServerEvent{
						RunId:            runID.String(),
						EventId:          eventID.String(),
						RunSeq:           runSeq,
						OccurredAtUnixUs: nowUs,
						Event: &architev1.ServerEvent_RunState{
							RunState: &architev1.RunStateChangedEvent{
								State:         architev1.RunState_RUN_STATE_CANCELLED,
								PreviousState: toProtoRunState(prevState),
								Reason:        req.GetReason(),
							},
						},
					}
					raw, mErr := proto.Marshal(ev)
					if mErr != nil {
						return identity.BinaryUUID{}, nil, mErr
					}
					return eventID, raw, nil
				},
			})
			if err != nil {
				return nil, nil, mapRunStoreError(err)
			}

			var postCommit func()
			if res.EventEmitted {
				postCommit = func() {
					s.notifyOutbox()
					if s.runDispatcher != nil {
						s.runDispatcher.CancelActive(runID)
					}
				}
			}

			return &architev1.CancelRunResponse{
				RunId:           runID.String(),
				State:           toProtoRunState(res.State),
				SettledAtRunSeq: res.SettledAtRunSeq,
			}, postCommit, nil
		},
	)
}

func (s *architeuthisServer) notifyOutbox() {
	if notifier, ok := s.runStore.(interface{ NotifyOutbox() }); ok {
		notifier.NotifyOutbox()
	}
}

func extractPrincipal(ctx context.Context) (identity.Principal, error) {
	principal, ok := identity.PrincipalFromContext(ctx)
	if !ok {
		return identity.Principal{}, status.Error(codes.Unauthenticated, "missing authenticated principal")
	}
	if principal.TenantID == identity.PlatformTenantUUID {
		return identity.Principal{}, architeerr.PlatformTenantForbiddenError("")
	}
	return principal, nil
}

func mapRunStoreError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	switch {
	case errors.Is(err, ports.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, ports.ErrInvalidInput):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ports.ErrOutboxBackpressure):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, ports.ErrRunTerminalNotCancel), errors.Is(err, ports.ErrConflict):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, ports.ErrIdempotencyConflict):
		return architeerr.IdempotencyConflictError("")
	case errors.Is(err, ports.ErrIdempotencyInProgress):
		return architeerr.IdempotencyInProgressError("")
	default:
		return status.Errorf(codes.Internal, "run store operation failed: %v", err)
	}
}

func toProtoRunSummary(s ports.RunSummary) *architev1.RunSummary {
	return &architev1.RunSummary{
		RunId:           s.RunID.String(),
		ScopeId:         s.ScopeID,
		Objective:       s.Objective,
		State:           toProtoRunState(s.State),
		EffectiveTier:   toProtoExecutionTier(s.EffectiveTier),
		LatestRunSeq:    s.NextRunSeq - 1,
		CreatedAtUnixUs: s.CreatedAtUs,
		UpdatedAtUnixUs: s.UpdatedAtUs,
	}
}

func toProtoRunState(s ports.RunState) architev1.RunState {
	switch s {
	case ports.RunStateQueued:
		return architev1.RunState_RUN_STATE_QUEUED
	case ports.RunStatePlanning:
		return architev1.RunState_RUN_STATE_PLANNING
	case ports.RunStateAwaitingHuman:
		return architev1.RunState_RUN_STATE_AWAITING_HUMAN
	case ports.RunStateRunning:
		return architev1.RunState_RUN_STATE_RUNNING
	case ports.RunStateVerifying:
		return architev1.RunState_RUN_STATE_VERIFYING
	case ports.RunStateIntegrating:
		return architev1.RunState_RUN_STATE_INTEGRATING
	case ports.RunStateFrozenEmergency:
		return architev1.RunState_RUN_STATE_FROZEN_EMERGENCY
	case ports.RunStateFrozenNeedsRetry:
		return architev1.RunState_RUN_STATE_FROZEN_NEEDS_RETRY
	case ports.RunStateCompleted:
		return architev1.RunState_RUN_STATE_COMPLETED
	case ports.RunStateFailedTerminal:
		return architev1.RunState_RUN_STATE_FAILED_TERMINAL
	case ports.RunStateCancelled:
		return architev1.RunState_RUN_STATE_CANCELLED
	default:
		return architev1.RunState_RUN_STATE_UNSPECIFIED
	}
}

func toPortRunState(s architev1.RunState) (ports.RunState, error) {
	switch s {
	case architev1.RunState_RUN_STATE_QUEUED:
		return ports.RunStateQueued, nil
	case architev1.RunState_RUN_STATE_PLANNING:
		return ports.RunStatePlanning, nil
	case architev1.RunState_RUN_STATE_AWAITING_HUMAN:
		return ports.RunStateAwaitingHuman, nil
	case architev1.RunState_RUN_STATE_RUNNING:
		return ports.RunStateRunning, nil
	case architev1.RunState_RUN_STATE_VERIFYING:
		return ports.RunStateVerifying, nil
	case architev1.RunState_RUN_STATE_INTEGRATING:
		return ports.RunStateIntegrating, nil
	case architev1.RunState_RUN_STATE_FROZEN_EMERGENCY:
		return ports.RunStateFrozenEmergency, nil
	case architev1.RunState_RUN_STATE_FROZEN_NEEDS_RETRY:
		return ports.RunStateFrozenNeedsRetry, nil
	case architev1.RunState_RUN_STATE_COMPLETED:
		return ports.RunStateCompleted, nil
	case architev1.RunState_RUN_STATE_FAILED_TERMINAL:
		return ports.RunStateFailedTerminal, nil
	case architev1.RunState_RUN_STATE_CANCELLED:
		return ports.RunStateCancelled, nil
	default:
		return "", errors.New("invalid run_state filter")
	}
}

func toProtoExecutionTier(t ports.ExecutionTier) architev1.ExecutionTier {
	switch t {
	case ports.ExecutionTierStandard:
		return architev1.ExecutionTier_EXECUTION_TIER_STANDARD
	default:
		return architev1.ExecutionTier_EXECUTION_TIER_UNSPECIFIED
	}
}

func toPortExecutionTier(t architev1.ExecutionTier) (ports.ExecutionTier, error) {
	switch t {
	case architev1.ExecutionTier_EXECUTION_TIER_STANDARD:
		return ports.ExecutionTierStandard, nil
	default:
		return 0, errors.New("invalid tier_filter")
	}
}

func encodeListRunsPageToken(c ports.RunCursor) string {
	var buf [listRunsTokenSize]byte
	buf[0] = listRunsTokenVersion
	ts := c.CreatedAtUs
	if ts < 0 {
		ts = 0
	}
	binary.BigEndian.PutUint64(buf[1:9], uint64(ts))
	rawID := c.RunID.Bytes()
	copy(buf[9:25], rawID[:])
	return base64.RawURLEncoding.EncodeToString(buf[:])
}

func decodeListRunsPageToken(token string) (ports.RunCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil || len(raw) != listRunsTokenSize || raw[0] != listRunsTokenVersion {
		return ports.RunCursor{}, errors.New("malformed page_token")
	}
	u64 := binary.BigEndian.Uint64(raw[1:9])
	if u64 > math.MaxInt64 {
		return ports.RunCursor{}, errors.New("page_token timestamp overflow")
	}
	runID, err := identity.BinaryUUIDFromBytes(raw[9:25])
	if err != nil {
		return ports.RunCursor{}, err
	}
	return ports.RunCursor{
		CreatedAtUs: int64(u64),
		RunID:       runID,
	}, nil
}
