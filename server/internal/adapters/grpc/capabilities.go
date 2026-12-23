package grpcserver

import (
	"context"
	"time"

	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/adapters/eventbus"
	"github.com/archite-os/archite/server/internal/ports"
)

type architeuthisServer struct {
	architev1.UnimplementedArchiteuthisServiceServer
	version           string
	idempExec         *IdempotencyExecutor
	runStore          ports.RunControlStore
	snapshotStore     ports.SnapshotStore
	logStore          ports.LogStore
	runDispatcher     ports.RunDispatcher
	eventBus          *eventbus.Bus
	replayRetention   time.Duration
	maxOutboxPending  int64
	streamSendTimeout time.Duration
	pageTokenKey      []byte
	now               func() time.Time
}

func (s *architeuthisServer) GetServerCapabilities(
	_ context.Context,
	_ *architev1.GetServerCapabilitiesRequest,
) (*architev1.GetServerCapabilitiesResponse, error) {
	return &architev1.GetServerCapabilitiesResponse{
		Capabilities: &architev1.ClientCapabilities{
			ServerVersion:      s.version,
			SupportedLanguages: []string{"en"},
		},
	}, nil
}
