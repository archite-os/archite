package grpcserver_test

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/adapters/eventbus"
	grpcserver "github.com/archite-os/archite/server/internal/adapters/grpc"
	"github.com/archite-os/archite/server/internal/adapters/outbox"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	grpc_health_v1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type blockingIdempotencyStore struct {
	ports.IdempotencyStore

	mu        sync.Mutex
	armedKey  string
	enteredCh chan struct{}
	releaseCh chan struct{}
}

func (s *blockingIdempotencyStore) arm(key string) (entered <-chan struct{}, release func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.armedKey = key
	s.enteredCh = make(chan struct{})
	s.releaseCh = make(chan struct{})
	var once sync.Once
	// Single-shot: armedKey is cleared on the first matching ExecuteIdempotent
	// call (see ExecuteIdempotent below). To block again, call arm() with a
	// fresh key or the same key after the first has been released.
	return s.enteredCh, func() {
		once.Do(func() { close(s.releaseCh) })
	}
}

func (s *blockingIdempotencyStore) ExecuteIdempotent(
	ctx context.Context,
	params ports.IdempotentTxParams,
	fn func(txCtx context.Context) (responseBytes []byte, postCommit func(), err error),
) (ports.IdempotentTxResult, error) {
	s.mu.Lock()
	armed := s.armedKey != "" && params.Key.IdempotencyKey == s.armedKey
	enteredCh := s.enteredCh
	releaseCh := s.releaseCh
	if armed {
		s.armedKey = ""
	}
	s.mu.Unlock()

	if armed {
		close(enteredCh)
		select {
		case <-releaseCh:
		case <-ctx.Done():
			return ports.IdempotentTxResult{}, ctx.Err()
		}
	}
	return s.IdempotencyStore.ExecuteIdempotent(ctx, params, fn)
}

type failingRunControlStore struct {
	ports.RunControlStore
	replay     *sqlite.ControlPlaneStore
	failCreate atomic.Bool
}

// ReplayAfter is delegated to a separate store because ports.RunControlStore
// does not embed ReplayAfter (it exposes CreateRunSummary, GetRunSummary,
// ListRunsSummary, CancelRun, GetRunReplayBounds). The wrapped RunControlStore
// is intentionally bypassed here; if RunControlStore ever gains ReplayAfter,
// this delegation must be switched to s.RunControlStore.ReplayAfter to avoid
// silently short-circuiting the decorator chain.
func (s *failingRunControlStore) ReplayAfter(ctx context.Context, params ports.ReplayAfterParams) ([]ports.Event, error) {
	return s.replay.ReplayAfter(ctx, params)
}

func (s *failingRunControlStore) CreateRunSummary(ctx context.Context, params ports.CreateRunSummaryParams) (ports.RunSummary, error) {
	summary, err := s.RunControlStore.CreateRunSummary(ctx, params)
	if err != nil {
		return summary, err
	}
	if s.failCreate.Load() {
		return ports.RunSummary{}, errors.New("injected post-create tx failure")
	}
	return summary, nil
}

type acceptanceEnv struct {
	db       *sqlite.DB
	store    *sqlite.ControlPlaneStore
	bus      *eventbus.Bus
	purger   *outbox.Purger
	client   architev1.ArchiteuthisServiceClient
	health   grpc_health_v1.HealthClient
	clock    *atomic.Int64
	idemWrap *blockingIdempotencyStore
	runWrap  *failingRunControlStore
}

func (e *acceptanceEnv) now() time.Time {
	return time.UnixMicro(e.clock.Load()).UTC()
}

func (e *acceptanceEnv) advance(d time.Duration) {
	e.clock.Add(d.Microseconds())
}

func newAcceptanceEnv(t *testing.T) *acceptanceEnv {
	t.Helper()

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "core.db")
	sockPath := filepath.Join(dir, "archite.sock")

	ctx, cancel := context.WithCancel(t.Context())
	db, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		cancel()
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close: %v", err)
		}
	})
	if err := migrations.Migrate(ctx, db); err != nil {
		cancel()
		t.Fatalf("migrations.Migrate: %v", err)
	}
	if err := migrations.SeedSystemTenants(ctx, db); err != nil {
		cancel()
		t.Fatalf("migrations.SeedSystemTenants: %v", err)
	}

	var clock atomic.Int64
	clock.Store(1_700_000_000_000_000)
	nowFn := func() time.Time {
		return time.UnixMicro(clock.Load()).UTC()
	}

	logger := obs.New(obs.Config{Level: slog.LevelError, Writer: io.Discard})
	store := sqlite.NewControlPlaneStoreWithOptions(db, sqlite.WithDefaultMaxOutboxPending(1024))
	bus := eventbus.New(eventbus.Config{BufferSize: 64})
	t.Cleanup(func() { _ = bus.Close() })

	dispatcher := outbox.NewDispatcher(store, bus, outbox.DispatcherConfig{
		PollInterval: 20 * time.Millisecond,
		Now:          nowFn,
	}, logger)
	store.SetOutboxWakeup(dispatcher.Notify)

	purger := outbox.NewPurger(store, outbox.PurgerConfig{
		Interval: time.Hour,
		Now:      nowFn,
	}, logger)

	bgCtx, bgCancel := context.WithCancel(ctx)
	var bgWG sync.WaitGroup
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		_ = dispatcher.Run(bgCtx)
	}()

	lis, err := grpcserver.Open(ctx, sockPath)
	if err != nil {
		bgCancel()
		bgWG.Wait()
		cancel()
		t.Fatalf("grpcserver.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := lis.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("lis.Close: %v", err)
		}
	})

	idemWrap := &blockingIdempotencyStore{IdempotencyStore: store}
	runWrap := &failingRunControlStore{RunControlStore: store, replay: store}

	srv := grpcserver.New(grpcserver.Config{
		Version:           "acceptance",
		ShutdownTimeout:   5 * time.Second,
		ReadyCheck:        db.PingContext,
		ControlPlaneStore: store,
		ReplayRetention:   ports.MinReplayRetention,
		MaxOutboxPending:  1024,
		EventBus:          bus,
		IdempotencyStore:  idemWrap,
		RunControlStore:   runWrap,
		SnapshotStore:     store,
		Clock:             nowFn,
	}, logger)

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ctx, lis.NetListener())
	}()
	t.Cleanup(func() {
		cancel()
		bgCancel()
		bgWG.Wait()
		select {
		case err := <-serveErr:
			if err != nil {
				t.Errorf("srv.Serve: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for srv.Serve exit")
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

	return &acceptanceEnv{
		db:       db,
		store:    store,
		bus:      bus,
		purger:   purger,
		client:   architev1.NewArchiteuthisServiceClient(conn),
		health:   grpc_health_v1.NewHealthClient(conn),
		clock:    &clock,
		idemWrap: idemWrap,
		runWrap:  runWrap,
	}
}

func currentTestOperatorID(t *testing.T) identity.OperatorID {
	t.Helper()
	var uidStr string
	if uid := os.Getuid(); uid >= 0 {
		uidStr = strconv.Itoa(uid)
	} else {
		u, err := user.Current()
		if err != nil {
			t.Fatalf("user.Current: %v", err)
		}
		uidStr = u.Uid
	}
	opID, err := identity.DeriveSoloOperatorID(uidStr)
	if err != nil {
		t.Fatalf("DeriveSoloOperatorID(%q): %v", uidStr, err)
	}
	return opID
}

func seedForeignTenantAndRun(t *testing.T, env *acceptanceEnv, now time.Time) (identity.TenantID, identity.BinaryUUID) {
	t.Helper()
	ctx := t.Context()
	tenantUUID := identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "tenant:foreign-acceptance")
	tenantID, err := identity.TenantIDFromBytes(tenantUUID[:])
	if err != nil {
		t.Fatalf("TenantIDFromBytes: %v", err)
	}
	nowUs := now.UTC().UnixMicro()
	if err := env.db.WithWriteTx(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(
			txCtx,
			`INSERT INTO tenants (tenant_id, slug, status, is_system, next_revocation_seq, created_at_us)
			 VALUES (?, ?, 'active', 0, 1, ?)
			 ON CONFLICT(tenant_id) DO NOTHING`,
			tenantID,
			"foreign-acceptance",
			nowUs,
		)
		return err
	}); err != nil {
		t.Fatalf("insert foreign tenant: %v", err)
	}

	runID, err := identity.NewUUIDv7At(now)
	if err != nil {
		t.Fatalf("NewUUIDv7At: %v", err)
	}
	if _, err := env.store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:      tenantID,
		RunID:         runID,
		ScopeID:       "foreign-scope",
		Objective:     "foreign objective",
		EffectiveTier: ports.ExecutionTierStandard,
		OccurredAtUs:  nowUs,
	}); err != nil {
		t.Fatalf("CreateRunSummary(foreign): %v", err)
	}
	return tenantID, runID
}

func flipTokenChar(b byte) string {
	if b == 'A' {
		return "B"
	}
	return "A"
}

func assertSnapshotResyncRequired(
	t *testing.T,
	client architev1.ArchiteuthisServiceClient,
	ctx context.Context,
	name, targetRunID, tok string,
) {
	t.Helper()
	_, err := client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{
		RunId:     targetRunID,
		PageSize:  2,
		PageToken: tok,
	})
	if status.Code(err) != codes.FailedPrecondition || !architeerr.HasReason(err, architeerr.ReasonResyncRequired) {
		t.Fatalf("%s: got (%s, %v), want FailedPrecondition + %s", name, status.Code(err), err, architeerr.ReasonResyncRequired)
	}
}

func marshalNodeStateEvent(
	t *testing.T,
	runID identity.BinaryUUID,
	eventID identity.BinaryUUID,
	runSeq int64,
	nodeID identity.BinaryUUID,
	state architev1.NodeState,
	tsUs int64,
) []byte {
	t.Helper()
	raw, err := proto.Marshal(&architev1.ServerEvent{
		RunId:            runID.String(),
		EventId:          eventID.String(),
		RunSeq:           runSeq,
		OccurredAtUnixUs: tsUs,
		Event: &architev1.ServerEvent_NodeState{
			NodeState: &architev1.NodeStateChangedEvent{
				NodeId: nodeID.String(),
				State:  state,
			},
		},
	})
	if err != nil {
		t.Fatalf("proto.Marshal(ServerEvent): %v", err)
	}
	return raw
}
