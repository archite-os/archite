package grpcserver

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/adapters/blob"
	"github.com/archite-os/archite/server/internal/adapters/eventbus"
	"github.com/archite-os/archite/server/internal/adapters/outbox"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/config"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type logStreamTestEnv struct {
	db       *sqlite.DB
	store    *sqlite.ControlPlaneStore
	bus      *eventbus.Bus
	logStore *blob.LogStore
	client   architev1.ArchiteuthisServiceClient
	conn     *grpc.ClientConn
	cancel   context.CancelFunc
}

func startLogStreamTestServer(t *testing.T, withBus bool, sendTimeout time.Duration) *logStreamTestEnv {
	t.Helper()

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "core.db")
	logsDir := filepath.Join(dir, "logs")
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

	logger := obs.New(obs.Config{Level: slog.LevelError, Writer: io.Discard})
	store := sqlite.NewControlPlaneStoreWithOptions(db, sqlite.WithDefaultMaxOutboxPending(1024))
	logStore, err := blob.NewLogStore(logsDir, store, config.DefaultLogRetention, ports.MaxLogChunkBytes)
	if err != nil {
		cancel()
		t.Fatalf("blob.NewLogStore: %v", err)
	}
	t.Cleanup(func() {
		if err := logStore.Close(); err != nil {
			t.Errorf("logStore.Close: %v", err)
		}
	})

	var bus *eventbus.Bus
	var bgWG sync.WaitGroup
	bgCtx, bgCancel := context.WithCancel(ctx)
	if withBus {
		bus = eventbus.New(eventbus.Config{BufferSize: 64})
		disp := outbox.NewDispatcher(store, bus, outbox.DispatcherConfig{
			PollInterval: 20 * time.Millisecond,
		}, logger)
		store.SetOutboxWakeup(disp.Notify)
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			_ = disp.Run(bgCtx)
		}()
	}

	lis, err := Open(ctx, sockPath)
	if err != nil {
		bgCancel()
		bgWG.Wait()
		if bus != nil {
			_ = bus.Close()
		}
		cancel()
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := lis.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("lis.Close: %v", err)
		}
	})

	srv := New(Config{
		Version:           "test-log-stream",
		ShutdownTimeout:   5 * time.Second,
		ReadyCheck:        db.PingContext,
		ControlPlaneStore: store,
		ReplayRetention:   ports.MinReplayRetention,
		MaxOutboxPending:  1024,
		EventBus:          bus,
		IdempotencyStore:  store,
		RunControlStore:   store,
		LogStore:          logStore,
		StreamSendTimeout: sendTimeout,
	}, logger)

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- srv.Serve(ctx, lis.NetListener())
	}()

	conn, err := grpc.NewClient("unix://"+sockPath, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		bgCancel()
		bgWG.Wait()
		if bus != nil {
			_ = bus.Close()
		}
		cancel()
		waitServeErr(t, serveErr)
		t.Fatalf("grpc.NewClient: %v", err)
	}

	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Errorf("conn.Close: %v", err)
		}
		cancel()
		bgCancel()
		bgWG.Wait()
		if bus != nil {
			_ = bus.Close()
		}
		waitServeErr(t, serveErr)
	})

	return &logStreamTestEnv{
		db:       db,
		store:    store,
		bus:      bus,
		logStore: logStore,
		client:   architev1.NewArchiteuthisServiceClient(conn),
		conn:     conn,
		cancel:   cancel,
	}
}

func seedAttemptAndNode(t *testing.T, store *sqlite.ControlPlaneStore, runID identity.BinaryUUID, label string) (identity.BinaryUUID, identity.BinaryUUID) {
	t.Helper()
	ctx := t.Context()
	nodeID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7 node: %v", err)
	}
	attemptID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7 attempt: %v", err)
	}
	if _, err := store.UpsertNode(ctx, ports.UpsertNodeParams{
		TenantID: identity.SoloLocalTenantUUID,
		RunID:    runID,
		NodeID:   nodeID,
		State:    ports.NodeStateRunning,
	}); err != nil {
		t.Fatalf("UpsertNode(%s): %v", label, err)
	}
	if _, err := store.CreateAttempt(ctx, ports.CreateAttemptParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        runID,
		NodeID:       nodeID,
		AttemptID:    attemptID,
		WorktreePath: t.TempDir(),
		StartedAtUs:  time.Now().UTC().UnixMicro(),
	}); err != nil {
		t.Fatalf("CreateAttempt(%s): %v", label, err)
	}
	return nodeID, attemptID
}

func collectLogChunks(t *testing.T, stream grpc.ServerStreamingClient[architev1.RunLogChunk]) []*architev1.RunLogChunk {
	t.Helper()
	var frames []*architev1.RunLogChunk
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return frames
		}
		if err != nil {
			t.Fatalf("stream.Recv: %v", err)
		}
		frames = append(frames, msg)
	}
}

func TestInvariant_StreamRunLogs_NegativeCursor_Rejected(t *testing.T) {
	env := startLogStreamTestServer(t, true, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	startResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "log-neg-cursor",
		ScopeId:        "repo/x",
		Objective:      "test",
	}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}

	cases := []struct {
		name string
		req  *architev1.StreamRunLogsRequest
		want codes.Code
	}{
		{
			name: "negative_after_run_seq",
			req:  &architev1.StreamRunLogsRequest{RunId: startResp.GetRunId(), AfterRunSeq: -1},
			want: codes.InvalidArgument,
		},
		{
			name: "negative_after_log_seq",
			req:  &architev1.StreamRunLogsRequest{RunId: startResp.GetRunId(), AfterLogSeq: -1},
			want: codes.InvalidArgument,
		},
		{
			name: "invalid_run_id",
			req:  &architev1.StreamRunLogsRequest{RunId: "not-a-uuid"},
			want: codes.InvalidArgument,
		},
		{
			name: "invalid_node_id",
			req:  &architev1.StreamRunLogsRequest{RunId: startResp.GetRunId(), NodeId: "bad-node"},
			want: codes.InvalidArgument,
		},
		{
			name: "invalid_attempt_id",
			req:  &architev1.StreamRunLogsRequest{RunId: startResp.GetRunId(), AttemptId: "bad-att"},
			want: codes.InvalidArgument,
		},
		{
			name: "unknown_run_id",
			req:  &architev1.StreamRunLogsRequest{RunId: "01950f08-9b7a-7d31-8b11-111111111111"},
			want: codes.NotFound,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st, err := env.client.StreamRunLogs(ctx, tc.req)
			if err == nil {
				_, err = st.Recv()
			}
			if status.Code(err) != tc.want {
				t.Fatalf("StreamRunLogs(%s) code = %v, want %v (err=%v)", tc.name, status.Code(err), tc.want, err)
			}
		})
	}
}

func TestStreamRunLogs_QueuedNonFollowReturnsImmediateEmptyEOF(t *testing.T) {
	env := startLogStreamTestServer(t, true, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	startResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "log-queued-eof",
		ScopeId:        "repo/x",
		Objective:      "queued",
	}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}

	st, err := env.client.StreamRunLogs(ctx, &architev1.StreamRunLogsRequest{
		RunId:  startResp.GetRunId(),
		Follow: false,
	})
	if err != nil {
		t.Fatalf("StreamRunLogs: %v", err)
	}
	frames := collectLogChunks(t, st)
	if len(frames) != 1 {
		t.Fatalf("frames len = %d, want 1", len(frames))
	}
	eof := frames[0]
	if !eof.GetEof() || eof.GetRunId() != startResp.GetRunId() || eof.GetStream() != "" || len(eof.GetChunk()) != 0 {
		t.Fatalf("unexpected EOF frame: %+v", eof)
	}
}

func TestStreamRunLogs_NodeAndAttemptFilters(t *testing.T) {
	env := startLogStreamTestServer(t, true, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	startResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "log-filters",
		ScopeId:        "repo/x",
		Objective:      "filters",
	}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	runID, err := identity.ParseBinaryUUID(startResp.GetRunId())
	if err != nil {
		t.Fatalf("ParseBinaryUUID: %v", err)
	}

	n1, a1 := seedAttemptAndNode(t, env.store, runID, "n1-a1")
	a2, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7 a2: %v", err)
	}
	if _, err := env.store.CreateAttempt(ctx, ports.CreateAttemptParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        runID,
		NodeID:       n1,
		AttemptID:    a2,
		WorktreePath: t.TempDir(),
		StartedAtUs:  time.Now().UTC().UnixMicro(),
	}); err != nil {
		t.Fatalf("CreateAttempt a2: %v", err)
	}
	n2, a3 := seedAttemptAndNode(t, env.store, runID, "n2-a3")

	for _, c := range []struct {
		nodeID    identity.BinaryUUID
		attemptID identity.BinaryUUID
		stream    ports.LogStreamName
		text      string
	}{
		{n1, a1, ports.LogStreamStdout, "n1-a1-msg\n"},
		{n1, a2, ports.LogStreamStderr, "n1-a2-msg\n"},
		{n2, a3, ports.LogStreamVerifier, "n2-a3-msg\n"},
	} {
		if _, err := env.logStore.PutChunk(ctx, ports.LogChunk{
			TenantID:  identity.SoloLocalTenantUUID,
			RunID:     runID,
			NodeID:    c.nodeID,
			AttemptID: c.attemptID,
			Stream:    c.stream,
			Data:      []byte(c.text),
		}); err != nil {
			t.Fatalf("PutChunk: %v", err)
		}
	}

	cases := []struct {
		name      string
		nodeID    string
		attemptID string
		want      []string
	}{
		{name: "wildcard", want: []string{"n1-a1-msg\n", "n1-a2-msg\n", "n2-a3-msg\n"}},
		{name: "node_n1", nodeID: n1.String(), want: []string{"n1-a1-msg\n", "n1-a2-msg\n"}},
		{name: "node_n1_attempt_a2", nodeID: n1.String(), attemptID: a2.String(), want: []string{"n1-a2-msg\n"}},
		{name: "attempt_a3_only", attemptID: a3.String(), want: []string{"n2-a3-msg\n"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st, err := env.client.StreamRunLogs(ctx, &architev1.StreamRunLogsRequest{
				RunId:     runID.String(),
				NodeId:    tc.nodeID,
				AttemptId: tc.attemptID,
				Follow:    false,
			})
			if err != nil {
				t.Fatalf("StreamRunLogs: %v", err)
			}
			frames := collectLogChunks(t, st)
			if len(frames) != len(tc.want)+1 {
				t.Fatalf("frames len = %d, want %d", len(frames), len(tc.want)+1)
			}
			for i, w := range tc.want {
				if frames[i].GetEof() || string(frames[i].GetChunk()) != w {
					t.Fatalf("frame[%d] = (%q, eof=%v), want %q", i, string(frames[i].GetChunk()), frames[i].GetEof(), w)
				}
			}
			last := frames[len(frames)-1]
			if !last.GetEof() || last.GetStream() != "" || len(last.GetChunk()) != 0 {
				t.Fatalf("trailing frame = %+v, want empty EOF", last)
			}
		})
	}
}

func TestStreamRunLogs_AfterLogSeqResumeAndLiveFollow(t *testing.T) {
	for _, withBus := range []bool{true, false} {
		name := "with_bus"
		if !withBus {
			name = "poll_fallback"
		}
		t.Run(name, func(t *testing.T) {
			env := startLogStreamTestServer(t, withBus, 0)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			startResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
				IdempotencyKey: "log-resume-" + name,
				ScopeId:        "repo/x",
				Objective:      "resume",
			}, grpc.WaitForReady(true))
			if err != nil {
				t.Fatalf("StartRun: %v", err)
			}
			runID, err := identity.ParseBinaryUUID(startResp.GetRunId())
			if err != nil {
				t.Fatalf("ParseBinaryUUID: %v", err)
			}
			nodeID, attemptID := seedAttemptAndNode(t, env.store, runID, name)

			for i := 1; i <= 2; i++ {
				if _, err := env.logStore.PutChunk(ctx, ports.LogChunk{
					TenantID:  identity.SoloLocalTenantUUID,
					RunID:     runID,
					NodeID:    nodeID,
					AttemptID: attemptID,
					Stream:    ports.LogStreamStdout,
					Data:      []byte{byte('0' + i)},
				}); err != nil {
					t.Fatalf("PutChunk(%d): %v", i, err)
				}
			}

			// Open live follow=true stream after chunks 1..2 exist.
			followStream, err := env.client.StreamRunLogs(ctx, &architev1.StreamRunLogsRequest{
				RunId:  runID.String(),
				Follow: true,
			})
			if err != nil {
				t.Fatalf("StreamRunLogs(follow): %v", err)
			}

			// Receive initial chunks 1 and 2 before writing 3 and 4 live.
			for wantSeq := int64(1); wantSeq <= 2; wantSeq++ {
				msg, rErr := followStream.Recv()
				if rErr != nil {
					t.Fatalf("follow Recv(%d): %v", wantSeq, rErr)
				}
				if msg.GetLogSeq() != wantSeq || msg.GetEof() {
					t.Fatalf("initial frame = %+v, want log_seq=%d", msg, wantSeq)
				}
			}

			for i := 3; i <= 4; i++ {
				if _, err := env.logStore.PutChunk(ctx, ports.LogChunk{
					TenantID:  identity.SoloLocalTenantUUID,
					RunID:     runID,
					NodeID:    nodeID,
					AttemptID: attemptID,
					Stream:    ports.LogStreamStdout,
					Data:      []byte{byte('0' + i)},
				}); err != nil {
					t.Fatalf("PutChunk(%d): %v", i, err)
				}
			}

			// Transition run to CANCELLED -> follow stream must drain 3, 4 and end with empty eof=true.
			if _, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
				IdempotencyKey: "cancel-" + name,
				RunId:          runID.String(),
				Reason:         "done",
			}); err != nil {
				t.Fatalf("CancelRun: %v", err)
			}

			tailFrames := collectLogChunks(t, followStream)
			if len(tailFrames) != 3 {
				t.Fatalf("tailFrames len = %d, want 3 (seqs 3,4 + eof)", len(tailFrames))
			}
			for idx, wantSeq := range []int64{3, 4} {
				if tailFrames[idx].GetLogSeq() != wantSeq || tailFrames[idx].GetEof() {
					t.Fatalf("tailFrames[%d] = %+v, want log_seq=%d", idx, tailFrames[idx], wantSeq)
				}
			}
			if !tailFrames[2].GetEof() || tailFrames[2].GetStream() != "" || len(tailFrames[2].GetChunk()) != 0 {
				t.Fatalf("trailing frame = %+v, want empty EOF", tailFrames[2])
			}

			// Resume with after_log_seq=2, follow=false -> exact chunks 3, 4 + empty eof=true.
			resumedStream, err := env.client.StreamRunLogs(ctx, &architev1.StreamRunLogsRequest{
				RunId:       runID.String(),
				AfterLogSeq: 2,
				Follow:      false,
			})
			if err != nil {
				t.Fatalf("StreamRunLogs(resume): %v", err)
			}
			resumed := collectLogChunks(t, resumedStream)
			if len(resumed) != 3 || resumed[0].GetLogSeq() != 3 || resumed[1].GetLogSeq() != 4 || !resumed[2].GetEof() {
				t.Fatalf("resumed frames = %+v, want log_seq 3,4 + EOF", resumed)
			}
		})
	}
}

func TestStreamRunLogs_EvictedReplayWindowReturnsResyncRequired(t *testing.T) {
	env := startLogStreamTestServer(t, true, 0)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	startResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "log-resync",
		ScopeId:        "repo/x",
		Objective:      "resync",
	}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	runID, err := identity.ParseBinaryUUID(startResp.GetRunId())
	if err != nil {
		t.Fatalf("ParseBinaryUUID: %v", err)
	}

	if err := env.db.WithWriteTx(ctx, func(txCtx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(txCtx, "UPDATE runs SET min_retained_run_seq = 5 WHERE run_id = ?", runID)
		return err
	}); err != nil {
		t.Fatalf("advance min_retained_run_seq: %v", err)
	}

	stErr, err := env.client.StreamRunLogs(ctx, &architev1.StreamRunLogsRequest{
		RunId:       runID.String(),
		AfterRunSeq: 2,
		Follow:      false,
	})
	if err == nil {
		_, err = stErr.Recv()
	}
	if status.Code(err) != codes.FailedPrecondition || !architeerr.HasReason(err, architeerr.ReasonResyncRequired) {
		t.Fatalf("StreamRunLogs(evicted) = (%v, %v), want FailedPrecondition + ERROR_CODE_RESYNC_REQUIRED", status.Code(err), err)
	}

	// Exactly MinRetainedRunSeq - 1 is within window and succeeds.
	stOK, err := env.client.StreamRunLogs(ctx, &architev1.StreamRunLogsRequest{
		RunId:       runID.String(),
		AfterRunSeq: 4,
		Follow:      false,
	})
	if err != nil {
		t.Fatalf("StreamRunLogs(boundary): %v", err)
	}
	frames := collectLogChunks(t, stOK)
	if len(frames) != 1 || !frames[0].GetEof() {
		t.Fatalf("boundary frames = %+v, want single EOF", frames)
	}
}

func TestStreamRunLogs_SendTimeoutReturnsResourceExhausted(t *testing.T) {
	defaultSrv := New(Config{}, nil)
	if defaultSrv == nil {
		t.Fatal("New returned nil")
	}
	// Verify default StreamSendTimeout config equals 5s.
	impl := &architeuthisServer{streamSendTimeout: config.DefaultStreamSendTimeout}
	if impl.streamSendTimeout != 5*time.Second {
		t.Fatalf("DefaultStreamSendTimeout = %v, want 5s", impl.streamSendTimeout)
	}

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "core.db")
	logsDir := filepath.Join(dir, "logs")
	sockPath := filepath.Join(dir, "archite.sock")

	ctx, cancel := context.WithCancel(t.Context())
	db, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		cancel()
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if err := migrations.Migrate(ctx, db); err != nil {
		cancel()
		t.Fatalf("migrations.Migrate: %v", err)
	}
	if err := migrations.SeedSystemTenants(ctx, db); err != nil {
		cancel()
		t.Fatalf("migrations.SeedSystemTenants: %v", err)
	}

	store := sqlite.NewControlPlaneStore(db)
	logStore, err := blob.NewLogStore(logsDir, store, config.DefaultLogRetention, ports.MaxLogChunkBytes)
	if err != nil {
		cancel()
		t.Fatalf("blob.NewLogStore: %v", err)
	}
	defer func() { _ = logStore.Close() }()

	handlerErrCh := make(chan error, 1)
	var handlerOnce sync.Once
	lis, err := Open(ctx, sockPath)
	if err != nil {
		cancel()
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = lis.Close() }()

	rawSrv := grpc.NewServer(
		grpc.Creds(NewSoloPeerCredentials()),
		grpc.WriteBufferSize(4*1024),
		grpc.ChainUnaryInterceptor(SoloIdentityUnaryInterceptor()),
		grpc.ChainStreamInterceptor(
			SoloIdentityStreamInterceptor(),
			func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
				err := handler(srv, ss)
				if info.FullMethod == "/archite.v1.ArchiteuthisService/StreamRunLogs" {
					handlerOnce.Do(func() { handlerErrCh <- err })
				}
				return err
			},
		),
	)
	architev1.RegisterArchiteuthisServiceServer(rawSrv, &architeuthisServer{
		version:           "timeout-test",
		idempExec:         NewIdempotencyExecutor(store, time.Now),
		runStore:          store,
		logStore:          logStore,
		replayRetention:   ports.MinReplayRetention,
		maxOutboxPending:  1024,
		streamSendTimeout: 40 * time.Millisecond,
		now:               time.Now,
	})
	serveErr := make(chan error, 1)
	go func() { serveErr <- rawSrv.Serve(lis.NetListener()) }()
	defer func() {
		rawSrv.Stop()
		cancel()
		if err := <-serveErr; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("rawSrv.Serve: %v", err)
		}
	}()

	conn, err := grpc.NewClient(
		"unix://"+sockPath,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithInitialWindowSize(64*1024),
		grpc.WithInitialConnWindowSize(64*1024),
		grpc.WithWriteBufferSize(4*1024),
		grpc.WithReadBufferSize(4*1024),
	)
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	client := architev1.NewArchiteuthisServiceClient(conn)

	callCtx, callCancel := context.WithTimeout(ctx, 15*time.Second)
	defer callCancel()

	startResp, err := client.StartRun(callCtx, &architev1.StartRunRequest{
		IdempotencyKey: "log-timeout",
		ScopeId:        "repo/x",
		Objective:      "timeout",
	}, grpc.WaitForReady(true))
	if err != nil {
		_ = conn.Close()
		t.Fatalf("StartRun: %v", err)
	}
	runID, err := identity.ParseBinaryUUID(startResp.GetRunId())
	if err != nil {
		_ = conn.Close()
		t.Fatalf("ParseBinaryUUID: %v", err)
	}
	nodeID, attemptID := seedAttemptAndNode(t, store, runID, "timeout")

	// Seed 10 x 64 KiB = 640 KiB in one PutChunk so HTTP/2 flow control fills without client Recv().
	bigChunk := bytes.Repeat([]byte("ABCD1234"), (10*ports.MaxLogChunkBytes)/8)
	if _, err := logStore.PutChunk(callCtx, ports.LogChunk{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     runID,
		NodeID:    nodeID,
		AttemptID: attemptID,
		Stream:    ports.LogStreamStdout,
		Data:      bigChunk,
	}); err != nil {
		_ = conn.Close()
		t.Fatalf("PutChunk: %v", err)
	}

	// Open stream and deliberately stop reading so server's stream.Send blocks past 40ms.
	_, err = client.StreamRunLogs(callCtx, &architev1.StreamRunLogsRequest{
		RunId:  runID.String(),
		Follow: false,
	})
	if err != nil {
		_ = conn.Close()
		t.Fatalf("StreamRunLogs open: %v", err)
	}

	select {
	case hErr := <-handlerErrCh:
		if status.Code(hErr) != codes.ResourceExhausted {
			_ = conn.Close()
			t.Fatalf("StreamRunLogs handler code = %v, want ResourceExhausted (err=%v)", status.Code(hErr), hErr)
		}
	case <-time.After(10 * time.Second):
		_ = conn.Close()
		t.Fatal("timed out waiting for StreamRunLogs send timeout")
	}

	// Close client conn and stop server before goleak checks goroutines.
	_ = conn.Close()
	rawSrv.Stop()
}

type unscrubbedMockLogStore struct {
	chunks []ports.LogChunk
}

func (m *unscrubbedMockLogStore) PutChunk(context.Context, ports.LogChunk) (ports.LogPutResult, error) {
	return ports.LogPutResult{}, nil
}

func (m *unscrubbedMockLogStore) OpenStream(_ context.Context, filter ports.LogFilter) ([]ports.LogChunk, error) {
	var out []ports.LogChunk
	for _, c := range m.chunks {
		if c.RunID == filter.RunID && c.LogSeq > filter.AfterLogSeq {
			out = append(out, c)
		}
	}
	return out, nil
}

func (m *unscrubbedMockLogStore) Subscribe(identity.TenantID, identity.BinaryUUID) (ports.LogSubscription, error) {
	return nil, errors.New("not used")
}

func (m *unscrubbedMockLogStore) PurgeExpired(context.Context, int64, int) (int64, error) {
	return 0, nil
}

func TestStreamRunLogs_DefensiveReadSideSecretScrub(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "core.db")
	sockPath := filepath.Join(dir, "archite.sock")

	ctx, cancel := context.WithCancel(t.Context())
	db, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		cancel()
		t.Fatalf("sqlite.Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if err := migrations.Migrate(ctx, db); err != nil {
		cancel()
		t.Fatalf("migrations.Migrate: %v", err)
	}
	if err := migrations.SeedSystemTenants(ctx, db); err != nil {
		cancel()
		t.Fatalf("migrations.SeedSystemTenants: %v", err)
	}
	store := sqlite.NewControlPlaneStore(db)

	runID, _ := identity.NewUUIDv7()
	nodeID, _ := identity.NewUUIDv7()
	attemptID, _ := identity.NewUUIDv7()
	if _, err := store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:      identity.SoloLocalTenantUUID,
		RunID:         runID,
		ScopeID:       "repo/x",
		Objective:     "scrub",
		EffectiveTier: ports.ExecutionTierStandard,
		OccurredAtUs:  time.Now().UTC().UnixMicro(),
	}); err != nil {
		cancel()
		t.Fatalf("CreateRunSummary: %v", err)
	}

	mockLogs := &unscrubbedMockLogStore{
		chunks: []ports.LogChunk{{
			TenantID:  identity.SoloLocalTenantUUID,
			RunID:     runID,
			NodeID:    nodeID,
			AttemptID: attemptID,
			RunSeq:    1,
			LogSeq:    1,
			Stream:    ports.LogStreamStdout,
			Data:      []byte("Authorization: Bearer supersecret999\ntoken sk-ant-verysecret123456\n"),
		}},
	}

	lis, err := Open(ctx, sockPath)
	if err != nil {
		cancel()
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = lis.Close() }()

	srv := New(Config{
		Version:           "test-scrub",
		ControlPlaneStore: store,
		IdempotencyStore:  store,
		RunControlStore:   store,
		LogStore:          mockLogs,
	}, obs.New(obs.Config{Level: slog.LevelError, Writer: io.Discard}))
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ctx, lis.NetListener()) }()
	defer func() {
		cancel()
		waitServeErr(t, serveErr)
	}()

	conn, err := grpc.NewClient("unix://"+sockPath, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	defer func() { _ = conn.Close() }()
	client := architev1.NewArchiteuthisServiceClient(conn)

	callCtx, callCancel := context.WithTimeout(ctx, 5*time.Second)
	defer callCancel()
	st, err := client.StreamRunLogs(callCtx, &architev1.StreamRunLogsRequest{
		RunId:  runID.String(),
		Follow: false,
	}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("StreamRunLogs: %v", err)
	}
	frames := collectLogChunks(t, st)
	if len(frames) != 2 {
		t.Fatalf("frames len = %d, want 2", len(frames))
	}
	got := string(frames[0].GetChunk())
	if strings.Contains(got, "supersecret999") || strings.Contains(got, "sk-ant-verysecret123456") {
		t.Fatalf("raw secret leaked on read: %q", got)
	}
	if !strings.Contains(got, obs.RedactedSecret) {
		t.Fatalf("expected %s in scrubbed chunk, got %q", obs.RedactedSecret, got)
	}
}
