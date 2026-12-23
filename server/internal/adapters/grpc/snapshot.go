package grpcserver

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *architeuthisServer) SyncRunSnapshot(ctx context.Context, req *architev1.SyncRunSnapshotRequest) (*architev1.SyncRunSnapshotResponse, error) {
	if s.snapshotStore == nil {
		return nil, status.Error(codes.Internal, "snapshot store is not configured")
	}
	if len(s.pageTokenKey) != snapshotPageTokenKeySize {
		return nil, status.Error(codes.Internal, "snapshot page_token key is not configured")
	}
	codec := &snapshotPageTokenCodec{key: s.pageTokenKey}

	principal, err := extractPrincipal(ctx)
	if err != nil {
		return nil, err
	}

	runID, err := identity.ParseBinaryUUID(req.GetRunId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid run_id")
	}

	limit := int(req.GetPageSize())
	if limit <= 0 {
		limit = ports.DefaultSnapshotPageSize
	}
	if limit > ports.MaxSnapshotPageSize {
		limit = ports.MaxSnapshotPageSize
	}

	now := s.now().UTC()
	nowUs := now.UnixMicro()
	if nowUs <= 0 {
		now = time.Now().UTC()
		nowUs = now.UnixMicro()
	}

	rawToken := req.GetPageToken()
	if rawToken == "" {
		page, err := s.snapshotStore.GetSnapshotPage1(ctx, principal.TenantID, runID, limit)
		if err != nil {
			return nil, mapSnapshotStoreError(err)
		}

		baseRunSeq := page.Summary.NextRunSeq - 1
		nodes := toProtoNodeSnapshots(page.Nodes)

		var nextToken string
		if page.HasMore && len(page.Nodes) > 0 {
			lastNodeID := page.Nodes[len(page.Nodes)-1].NodeID
			nextToken, err = codec.Sign(principal.TenantID, principal.OperatorID, runID, baseRunSeq, lastNodeID, nowUs)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "sign snapshot page_token: %v", err)
			}
		}

		return &architev1.SyncRunSnapshotResponse{
			BaseRunSeq:    baseRunSeq,
			Summary:       toProtoRunSummary(page.Summary),
			Nodes:         nodes,
			NextPageToken: nextToken,
		}, nil
	}

	tok, err := codec.Verify(rawToken, principal.TenantID, principal.OperatorID, runID, nowUs)
	if err != nil {
		return nil, err
	}

	page, err := s.snapshotStore.GetSnapshotNextPage(ctx, principal.TenantID, runID, tok.LastNodeID, limit)
	if err != nil {
		return nil, mapSnapshotStoreError(err)
	}
	if tok.BaseRunSeq < page.MinRetainedRunSeq {
		return nil, architeerr.ResyncRequiredError("snapshot base_run_seq is outside retained replay window")
	}

	nodes := toProtoNodeSnapshots(page.Nodes)
	var nextToken string
	if page.HasMore && len(page.Nodes) > 0 {
		lastNodeID := page.Nodes[len(page.Nodes)-1].NodeID
		// Preserve base_run_seq and issued_at_us from Page 1 across the full snapshot walk.
		nextToken, err = codec.Sign(principal.TenantID, principal.OperatorID, runID, tok.BaseRunSeq, lastNodeID, tok.IssuedAtUs)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "sign snapshot page_token: %v", err)
		}
	}

	return &architev1.SyncRunSnapshotResponse{
		Nodes:         nodes,
		NextPageToken: nextToken,
	}, nil
}

func mapSnapshotStoreError(err error) error {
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
	case errors.Is(err, ports.ErrResyncRequired):
		return architeerr.ResyncRequiredError(err.Error())
	default:
		return status.Errorf(codes.Internal, "snapshot store operation failed: %v", err)
	}
}

func toProtoNodeSnapshots(nodes []ports.Node) []*architev1.NodeSnapshot {
	if len(nodes) == 0 {
		return nil
	}
	out := make([]*architev1.NodeSnapshot, len(nodes))
	for i, n := range nodes {
		var retries int32
		if n.InfraRetries >= math.MaxInt32 {
			retries = math.MaxInt32
		} else if n.InfraRetries > 0 {
			retries = int32(n.InfraRetries)
		}
		out[i] = &architev1.NodeSnapshot{
			NodeId:            n.NodeID.String(),
			State:             toProtoNodeState(n.State),
			LastAppliedRunSeq: n.LastAppliedRunSeq,
			InfraRetries:      retries,
			CreatedAtUnixUs:   n.CreatedAtUs,
			UpdatedAtUnixUs:   n.UpdatedAtUs,
		}
	}
	return out
}

func toProtoNodeState(s ports.NodeState) architev1.NodeState {
	switch s {
	case ports.NodeStatePending:
		return architev1.NodeState_NODE_STATE_PENDING
	case ports.NodeStateRunning:
		return architev1.NodeState_NODE_STATE_RUNNING
	case ports.NodeStateCompleted:
		return architev1.NodeState_NODE_STATE_COMPLETED
	case ports.NodeStateFailed:
		return architev1.NodeState_NODE_STATE_FAILED
	case ports.NodeStateCancelled:
		return architev1.NodeState_NODE_STATE_CANCELLED
	case ports.NodeStateSkipped:
		return architev1.NodeState_NODE_STATE_SKIPPED
	default:
		return architev1.NodeState_NODE_STATE_UNSPECIFIED
	}
}
