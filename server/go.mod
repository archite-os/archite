module github.com/archite-os/archite/server

go 1.27.5

require (
	github.com/archite-os/archite/pkg/protocol v0.0.0
	google.golang.org/grpc v1.86.0
)

require (
	go.uber.org/goleak v1.3.0 // indirect
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/archite-os/archite/pkg/protocol => ../pkg/protocol
