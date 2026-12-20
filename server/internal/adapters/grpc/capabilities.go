package grpcserver

import (
	"context"

	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
)

type architeuthisServer struct {
	architev1.UnimplementedArchiteuthisServiceServer
	version string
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
