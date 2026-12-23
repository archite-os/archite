package runner_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/adapters/runner"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite/migrations"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
	"go.uber.org/goleak"
	"google.golang.org/protobuf/proto"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type capturedChunk struct {
	stream ports.LogStreamName
	data   []byte
}

type fakeCLIAdapterRegistry struct {
	mu       sync.Mutex
	scripts  map[string]string
	verifyFn func(ctx context.Context, adapterID string) error
	compFn   func(ctx context.Context, adapterID string, req ports.AdapterExecRequest) (ports.CompiledCommand, error)
}

func newFakeCLIAdapterRegistry() *fakeCLIAdapterRegistry {
	return &fakeCLIAdapterRegistry{scripts: make(map[string]string)}
}

func (r *fakeCLIAdapterRegistry) Register(adapterID, scriptPath string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.scripts[adapterID] = scriptPath
}

func (r *fakeCLIAdapterRegistry) VerifyBinary(ctx context.Context, adapterID string) error {
	if r.verifyFn != nil {
		return r.verifyFn(ctx, adapterID)
	}
	r.mu.Lock()
	_, ok := r.scripts[adapterID]
	r.mu.Unlock()
	if !ok {
		return fmt.Errorf("unknown adapter %q", adapterID)
	}
	return nil
}

func (r *fakeCLIAdapterRegistry) Compile(ctx context.Context, adapterID string, req ports.AdapterExecRequest) (ports.CompiledCommand, error) {
	if r.compFn != nil {
		return r.compFn(ctx, adapterID, req)
	}
	r.mu.Lock()
	scriptPath, ok := r.scripts[adapterID]
	r.mu.Unlock()
	if !ok {
		return ports.CompiledCommand{}, fmt.Errorf("unknown adapter %q", adapterID)
	}
	return ports.CompiledCommand{
		Argv:    []string{scriptPath, req.Prompt},
		Env:     []string{"PATH=" + os.Getenv("PATH")},
		Workdir: req.WorktreePath,
	}, nil
}

type fakeWorktreeManager struct {
	root     string
	baseSHA  string
	createFn func(ctx context.Context, repoPath string, runID identity.BinaryUUID, baseRef string) (ports.WorktreeInfo, error)
}

func newFakeWorktreeManager(root string) *fakeWorktreeManager {
	return &fakeWorktreeManager{
		root:    root,
		baseSHA: "0123456789abcdef0123456789abcdef01234567",
	}
}

func (w *fakeWorktreeManager) CreateWorktree(ctx context.Context, repoPath string, runID identity.BinaryUUID, baseRef string) (ports.WorktreeInfo, error) {
	if w.createFn != nil {
		return w.createFn(ctx, repoPath, runID, baseRef)
	}
	wtPath := filepath.Join(w.root, runID.String())
	if err := os.MkdirAll(wtPath, 0o755); err != nil {
		return ports.WorktreeInfo{}, err
	}
	return ports.WorktreeInfo{Path: wtPath, BaseSHA: w.baseSHA}, nil
}

func (w *fakeWorktreeManager) DiffStat(context.Context, string, string) (string, error) {
	return "", nil
}

func (w *fakeWorktreeManager) Diff(context.Context, string, string) (string, error) {
	return "", nil
}

func (w *fakeWorktreeManager) RemoveWorktree(context.Context, string, string) error {
	return nil
}

type fakeLogStore struct {
	mu     sync.Mutex
	chunks []ports.LogChunk
	next   map[identity.BinaryUUID]int64
}

func newFakeLogStore() *fakeLogStore {
	return &fakeLogStore{next: make(map[identity.BinaryUUID]int64)}
}

func (l *fakeLogStore) PutChunk(_ context.Context, chunk ports.LogChunk) (ports.LogPutResult, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	seq := l.next[chunk.RunID] + 1
	l.next[chunk.RunID] = seq
	cp := chunk
	cp.LogSeq = seq
	cp.Data = append([]byte(nil), chunk.Data...)
	l.chunks = append(l.chunks, cp)
	return ports.LogPutResult{
		FirstLogSeq: seq,
		LastLogSeq:  seq,
		RunSeq:      1,
		Chunks:      []ports.LogChunk{cp},
	}, nil
}

func (l *fakeLogStore) OpenStream(_ context.Context, filter ports.LogFilter) ([]ports.LogChunk, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []ports.LogChunk
	for _, c := range l.chunks {
		if c.RunID == filter.RunID && c.LogSeq > filter.AfterLogSeq {
			out = append(out, c)
		}
	}
	return out, nil
}

func (l *fakeLogStore) Subscribe(identity.TenantID, identity.BinaryUUID) (ports.LogSubscription, error) {
	return nil, errors.New("not implemented")
}

func (l *fakeLogStore) PurgeExpired(context.Context, int64, int) (int64, error) {
	return 0, nil
}

func (l *fakeLogStore) ChunksForRun(runID identity.BinaryUUID) []ports.LogChunk {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []ports.LogChunk
	for _, c := range l.chunks {
		if c.RunID == runID {
			out = append(out, c)
		}
	}
	return out
}

type runnerTestEnv struct {
	db        *sqlite.DB
	store     *sqlite.ControlPlaneStore
	adapters  *fakeCLIAdapterRegistry
	worktrees *fakeWorktreeManager
	logs      *fakeLogStore
	provider  *runner.LocalProvider
}

func setupTestEnv(t *testing.T, tweakCfg func(*runner.Config)) *runnerTestEnv {
	t.Helper()
	ctx := t.Context()
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "core.db")

	db, err := sqlite.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close: %v", err)
		}
	})
	if err := migrations.Migrate(ctx, db); err != nil {
		t.Fatalf("migrations.Migrate: %v", err)
	}
	if err := migrations.SeedSystemTenants(ctx, db); err != nil {
		t.Fatalf("migrations.SeedSystemTenants: %v", err)
	}

	store := sqlite.NewControlPlaneStore(db)
	adapters := newFakeCLIAdapterRegistry()
	worktrees := newFakeWorktreeManager(filepath.Join(tmpDir, "workspaces"))
	logs := newFakeLogStore()

	cfg := runner.DefaultConfig()
	cfg.Workers = 2
	cfg.LogFlushInterval = 20 * time.Millisecond
	if tweakCfg != nil {
		tweakCfg(&cfg)
	}

	provider, err := runner.NewLocalProvider(runner.Dependencies{
		ControlPlane: store,
		RunControl:   store,
		ExecutionRun: store,
		Attempts:     store,
		Adapters:     adapters,
		Worktrees:    worktrees,
		Logs:         logs,
	}, cfg, nil)
	if err != nil {
		t.Fatalf("NewLocalProvider: %v", err)
	}

	return &runnerTestEnv{
		db:        db,
		store:     store,
		adapters:  adapters,
		worktrees: worktrees,
		logs:      logs,
		provider:  provider,
	}
}

func mustCreateQueuedRun(t *testing.T, env *runnerTestEnv, adapterID, repoPath, baseRef, objective string) identity.BinaryUUID {
	t.Helper()
	now := time.Now().UTC()
	runID, err := identity.NewUUIDv7At(now)
	if err != nil {
		t.Fatalf("NewUUIDv7At runID: %v", err)
	}
	evID, err := identity.NewUUIDv7At(now)
	if err != nil {
		t.Fatalf("NewUUIDv7At evID: %v", err)
	}
	raw, err := proto.Marshal(&architev1.ServerEvent{
		RunId:            runID.String(),
		EventId:          evID.String(),
		RunSeq:           1,
		OccurredAtUnixUs: now.UnixMicro(),
		Event: &architev1.ServerEvent_RunState{
			RunState: &architev1.RunStateChangedEvent{
				State:         architev1.RunState_RUN_STATE_QUEUED,
				PreviousState: architev1.RunState_RUN_STATE_UNSPECIFIED,
			},
		},
	})
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	if _, err := env.store.CreateRunSummary(t.Context(), ports.CreateRunSummaryParams{
		TenantID:         identity.SoloLocalTenantUUID,
		RunID:            runID,
		EventID:          evID,
		ScopeID:          "repo/test",
		Objective:        objective,
		EffectiveTier:    ports.ExecutionTierStandard,
		AdapterID:        adapterID,
		RepoPath:         repoPath,
		BaseRef:          baseRef,
		OccurredAtUs:     now.UnixMicro(),
		ReplayRetention:  ports.MinReplayRetention,
		ServerEventBytes: raw,
	}); err != nil {
		t.Fatalf("CreateRunSummary: %v", err)
	}
	return runID
}

func waitForRunState(t *testing.T, store *sqlite.ControlPlaneStore, runID identity.BinaryUUID, want ports.RunState, timeout time.Duration) ports.RunSummary {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		sum, err := store.GetRunSummary(t.Context(), identity.SoloLocalTenantUUID, runID)
		if err == nil && sum.State == want {
			return sum
		}
		time.Sleep(15 * time.Millisecond)
	}
	sum, err := store.GetRunSummary(t.Context(), identity.SoloLocalTenantUUID, runID)
	t.Fatalf("timed out waiting for run %s state=%s (last=(%+v, err=%v))", runID, want, sum, err)
	return ports.RunSummary{}
}

func waitForAttemptFinished(t *testing.T, store *sqlite.ControlPlaneStore, runID identity.BinaryUUID, timeout time.Duration) ports.ExecutionAttempt {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		atts, err := store.ListAttemptsByRun(t.Context(), identity.SoloLocalTenantUUID, runID)
		if err == nil && len(atts) > 0 && atts[0].State != ports.AttemptStateRunning {
			return atts[0]
		}
		time.Sleep(15 * time.Millisecond)
	}
	atts, err := store.ListAttemptsByRun(t.Context(), identity.SoloLocalTenantUUID, runID)
	t.Fatalf("timed out waiting for finished attempt on %s (last=(%+v, err=%v))", runID, atts, err)
	return ports.ExecutionAttempt{}
}

func TestLocalProvider_ExitZeroAndFileEdit(t *testing.T) {
	env := setupTestEnv(t, nil)

	repoDir := t.TempDir()
	scriptPath := filepath.Join(t.TempDir(), "edit.sh")
	script := `#!/usr/bin/env bash
set -euo pipefail
printf 'edited by %s\n' "$1" > result.txt
printf 'hello-stdout\n'
printf 'hello-stderr\n' >&2
`
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}
	env.adapters.Register("test-cli", scriptPath)

	runID := mustCreateQueuedRun(t, env, "test-cli", repoDir, "HEAD", "create result.txt")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := env.provider.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		cancel()
		env.provider.Wait()
	}()

	env.provider.Wakeup(runID)

	sum := waitForRunState(t, env.store, runID, ports.RunStateCompleted, 5*time.Second)
	if sum.BaseSHA != env.worktrees.baseSHA {
		t.Fatalf("BaseSHA = %q, want %q", sum.BaseSHA, env.worktrees.baseSHA)
	}

	att := waitForAttemptFinished(t, env.store, runID, 5*time.Second)
	if att.State != ports.AttemptStateCompleted || att.ExitCode == nil || *att.ExitCode != 0 {
		t.Fatalf("attempt = %+v, want COMPLETED exit_code=0", att)
	}

	edited, err := os.ReadFile(filepath.Join(att.WorktreePath, "result.txt"))
	if err != nil {
		t.Fatalf("ReadFile result.txt: %v", err)
	}
	if strings.TrimSpace(string(edited)) != "edited by create result.txt" {
		t.Fatalf("result.txt = %q", string(edited))
	}

	nodes, err := env.store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil || len(nodes) != 1 || nodes[0].State != ports.NodeStateCompleted {
		t.Fatalf("nodes = (%+v, %v), want 1 completed node", nodes, err)
	}

	chunks := env.logs.ChunksForRun(runID)
	var outAll, errAll strings.Builder
	for _, c := range chunks {
		switch c.Stream {
		case ports.LogStreamStdout:
			outAll.Write(c.Data)
		case ports.LogStreamStderr:
			errAll.Write(c.Data)
		}
	}
	if !strings.Contains(outAll.String(), "hello-stdout") || !strings.Contains(errAll.String(), "hello-stderr") {
		t.Fatalf("captured stdout=%q stderr=%q", outAll.String(), errAll.String())
	}
}

func TestLocalProvider_NonZeroExitAndPreExecFailure(t *testing.T) {
	t.Run("non_zero_exit", func(t *testing.T) {
		env := setupTestEnv(t, nil)
		repoDir := t.TempDir()
		scriptPath := filepath.Join(t.TempDir(), "fail.sh")
		if err := os.WriteFile(scriptPath, []byte("#!/usr/bin/env bash\nprintf 'boom\\n' >&2\nexit 7\n"), 0o755); err != nil {
			t.Fatalf("write script: %v", err)
		}
		env.adapters.Register("fail-cli", scriptPath)

		runID := mustCreateQueuedRun(t, env, "fail-cli", repoDir, "HEAD", "fail with 7")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		if err := env.provider.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() {
			cancel()
			env.provider.Wait()
		}()

		env.provider.Wakeup(runID)
		waitForRunState(t, env.store, runID, ports.RunStateFailedTerminal, 5*time.Second)

		att := waitForAttemptFinished(t, env.store, runID, 5*time.Second)
		if att.State != ports.AttemptStateFailed || att.ExitCode == nil || *att.ExitCode != 7 {
			t.Fatalf("attempt = %+v, want FAILED exit_code=7", att)
		}
		nodes, err := env.store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, runID)
		if err != nil || len(nodes) != 1 || nodes[0].State != ports.NodeStateFailed {
			t.Fatalf("nodes = (%+v, %v), want 1 failed node", nodes, err)
		}
		if len(env.logs.ChunksForRun(runID)) == 0 {
			t.Fatalf("expected stderr log chunk to be captured before failure")
		}
	})

	t.Run("unknown_adapter_fails_attempt_and_run", func(t *testing.T) {
		env := setupTestEnv(t, nil)
		runID := mustCreateQueuedRun(t, env, "missing-adapter", t.TempDir(), "HEAD", "missing")

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		if err := env.provider.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() {
			cancel()
			env.provider.Wait()
		}()

		env.provider.Wakeup(runID)
		waitForRunState(t, env.store, runID, ports.RunStateFailedTerminal, 5*time.Second)

		att := waitForAttemptFinished(t, env.store, runID, 5*time.Second)
		if att.State != ports.AttemptStateFailed || att.ExitCode != nil {
			t.Fatalf("attempt = %+v, want FAILED with nil exit_code", att)
		}
	})

	t.Run("worktree_failure_fails_run_and_node", func(t *testing.T) {
		env := setupTestEnv(t, nil)
		env.worktrees.createFn = func(context.Context, string, identity.BinaryUUID, string) (ports.WorktreeInfo, error) {
			return ports.WorktreeInfo{}, errors.New("git worktree boom")
		}
		runID := mustCreateQueuedRun(t, env, "any", t.TempDir(), "HEAD", "worktree fail")

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		if err := env.provider.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() {
			cancel()
			env.provider.Wait()
		}()

		env.provider.Wakeup(runID)
		waitForRunState(t, env.store, runID, ports.RunStateFailedTerminal, 5*time.Second)

		nodes, err := env.store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, runID)
		if err != nil || len(nodes) != 1 || nodes[0].State != ports.NodeStateFailed {
			t.Fatalf("nodes = (%+v, %v), want 1 failed node", nodes, err)
		}
		atts, err := env.store.ListAttemptsByRun(ctx, identity.SoloLocalTenantUUID, runID)
		if err != nil || len(atts) != 0 {
			t.Fatalf("attempts = (%+v, %v), want 0 attempts", atts, err)
		}
	})
}

func TestLocalProvider_BootRecovery(t *testing.T) {
	env := setupTestEnv(t, nil)
	ctx := t.Context()

	// 1. Seed orphaned RUNNING run + RUNNING node + RUNNING attempt.
	orphanRunID, err := identity.NewUUIDv7At(time.Now().UTC().Add(-2 * time.Second))
	if err != nil {
		t.Fatalf("NewUUIDv7At orphan: %v", err)
	}
	orphanNodeID, err := identity.NewUUIDv7At(time.Now().UTC().Add(-2 * time.Second))
	if err != nil {
		t.Fatalf("NewUUIDv7At orphan node: %v", err)
	}
	orphanAttemptID, err := identity.NewUUIDv7At(time.Now().UTC().Add(-2 * time.Second))
	if err != nil {
		t.Fatalf("NewUUIDv7At orphan att: %v", err)
	}
	if _, err := env.store.CreateRunSummary(ctx, ports.CreateRunSummaryParams{
		TenantID:        identity.SoloLocalTenantUUID,
		RunID:           orphanRunID,
		ScopeID:         "repo/orphan",
		Objective:       "crashed run",
		AdapterID:       "ok-cli",
		RepoPath:        t.TempDir(),
		BaseRef:         "HEAD",
		OccurredAtUs:    time.Now().UTC().UnixMicro(),
		ReplayRetention: ports.MinReplayRetention,
	}); err != nil {
		t.Fatalf("CreateRunSummary orphan: %v", err)
	}
	expectedPending := ports.RunStatusPending
	if _, err := env.store.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:  identity.SoloLocalTenantUUID,
		RunID:     orphanRunID,
		EventType: "run.state_changed",
		Run: &ports.RunMutation{
			Status:         ports.RunStatusRunning,
			ExpectedStatus: &expectedPending,
			RunState:       ports.RunStateRunning,
		},
		Node: &ports.NodeMutation{
			NodeID: orphanNodeID,
			State:  ports.NodeStateRunning,
		},
	}); err != nil {
		t.Fatalf("AtomicEmit claim orphan: %v", err)
	}
	if _, err := env.store.CreateAttempt(ctx, ports.CreateAttemptParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        orphanRunID,
		NodeID:       orphanNodeID,
		AttemptID:    orphanAttemptID,
		WorktreePath: "/tmp/orphan-wt",
		StartedAtUs:  time.Now().UTC().UnixMicro(),
	}); err != nil {
		t.Fatalf("CreateAttempt orphan: %v", err)
	}

	// 2. Seed pre-existing QUEUED dispatchable run and non-dispatchable QUEUED run.
	scriptPath := filepath.Join(t.TempDir(), "ok.sh")
	if err := os.WriteFile(scriptPath, []byte("#!/usr/bin/env bash\nprintf 'resumed\\n'\n"), 0o755); err != nil {
		t.Fatalf("write ok.sh: %v", err)
	}
	env.adapters.Register("ok-cli", scriptPath)
	queuedDispatchableID := mustCreateQueuedRun(t, env, "ok-cli", t.TempDir(), "HEAD", "resume me")
	queuedNonDispatchableID := mustCreateQueuedRun(t, env, "", "", "", "legacy no target")

	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()
	if err := env.provider.Start(runCtx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		runCancel()
		env.provider.Wait()
	}()

	// Verify orphan transitioned to FAILED_TERMINAL (INTERRUPTED), node FAILED, attempt INTERRUPTED.
	orphanSum := waitForRunState(t, env.store, orphanRunID, ports.RunStateFailedTerminal, 5*time.Second)
	if orphanSum.State != ports.RunStateFailedTerminal {
		t.Fatalf("orphan state = %s, want FAILED_TERMINAL", orphanSum.State)
	}
	orphanAtt, err := env.store.GetAttempt(ctx, identity.SoloLocalTenantUUID, orphanRunID, orphanNodeID, orphanAttemptID)
	if err != nil {
		t.Fatalf("GetAttempt orphan: %v", err)
	}
	if orphanAtt.State != ports.AttemptStateInterrupted {
		t.Fatalf("orphan attempt = %s, want INTERRUPTED", orphanAtt.State)
	}
	orphanNodes, err := env.store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, orphanRunID)
	if err != nil || len(orphanNodes) != 1 || orphanNodes[0].State != ports.NodeStateFailed {
		t.Fatalf("orphan nodes = (%+v, %v), want 1 failed node", orphanNodes, err)
	}

	events, err := env.store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       orphanRunID,
		AfterRunSeq: 2,
		Limit:       10,
	})
	if err != nil || len(events) != 1 {
		t.Fatalf("orphan ReplayAfter = (%+v, %v), want 1 event", events, err)
	}
	var pb architev1.ServerEvent
	if err := proto.Unmarshal(events[0].Payload, &pb); err != nil {
		t.Fatalf("Unmarshal orphan ServerEvent: %v", err)
	}
	if rs := pb.GetRunState(); rs == nil || rs.GetState() != architev1.RunState_RUN_STATE_FAILED_TERMINAL || rs.GetReason() != "INTERRUPTED" {
		t.Fatalf("orphan RunStateChanged = %+v, want FAILED_TERMINAL reason=INTERRUPTED", rs)
	}

	// Verify pre-existing dispatchable QUEUED run was picked up & completed.
	waitForRunState(t, env.store, queuedDispatchableID, ports.RunStateCompleted, 5*time.Second)

	// Non-dispatchable QUEUED run must remain QUEUED.
	nonDispSum, err := env.store.GetRunSummary(ctx, identity.SoloLocalTenantUUID, queuedNonDispatchableID)
	if err != nil {
		t.Fatalf("GetRunSummary non-dispatchable: %v", err)
	}
	if nonDispSum.State != ports.RunStateQueued {
		t.Fatalf("non-dispatchable state = %s, want QUEUED", nonDispSum.State)
	}
}

func TestLocalProvider_GracefulShutdownSettlesInterrupted(t *testing.T) {
	env := setupTestEnv(t, func(cfg *runner.Config) {
		cfg.GraceTimeout = 50 * time.Millisecond
	})

	repoDir := t.TempDir()
	readyFile := filepath.Join(repoDir, "ready")
	scriptPath := filepath.Join(t.TempDir(), "sleep.sh")
	script := fmt.Sprintf("#!/usr/bin/env bash\ntouch %q\nsleep 30\n", readyFile)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}
	env.adapters.Register("sleep-cli", scriptPath)
	runID := mustCreateQueuedRun(t, env, "sleep-cli", repoDir, "HEAD", "sleep until shutdown")

	runCtx, runCancel := context.WithCancel(t.Context())
	if err := env.provider.Start(runCtx); err != nil {
		runCancel()
		t.Fatalf("Start: %v", err)
	}
	env.provider.Wakeup(runID)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyFile); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(readyFile); err != nil {
		runCancel()
		env.provider.Wait()
		t.Fatalf("script never became ready: %v", err)
	}

	runCancel()
	env.provider.Wait()

	sum, err := env.store.GetRunSummary(t.Context(), identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("GetRunSummary: %v", err)
	}
	if sum.State != ports.RunStateFailedTerminal {
		t.Fatalf("run state after shutdown = %s, want FAILED_TERMINAL", sum.State)
	}
	atts, err := env.store.ListAttemptsByRun(t.Context(), identity.SoloLocalTenantUUID, runID)
	if err != nil || len(atts) != 1 || atts[0].State != ports.AttemptStateInterrupted {
		t.Fatalf("attempts after shutdown = (%+v, %v), want 1 INTERRUPTED", atts, err)
	}
}

func TestLocalProvider_ValidationRejectsInvalidConfigAndDeps(t *testing.T) {
	env := setupTestEnv(t, nil)
	validDeps := runner.Dependencies{
		ControlPlane: env.store,
		RunControl:   env.store,
		ExecutionRun: env.store,
		Attempts:     env.store,
		Adapters:     env.adapters,
		Worktrees:    env.worktrees,
		Logs:         env.logs,
	}

	cfgChecks := []struct {
		name  string
		tweak func(*runner.Config)
	}{
		{"zero_worktree_timeout", func(c *runner.Config) { c.WorktreeTimeout = 0 }},
		{"neg_grace_timeout", func(c *runner.Config) { c.GraceTimeout = -time.Second }},
		{"zero_log_flush_interval", func(c *runner.Config) { c.LogFlushInterval = 0 }},
		{"zero_max_log_chunk_bytes", func(c *runner.Config) { c.MaxLogChunkBytes = 0 }},
		{"too_large_max_log_chunk_bytes", func(c *runner.Config) { c.MaxLogChunkBytes = ports.MaxLogChunkBytes + 1 }},
		{"zero_queue_size", func(c *runner.Config) { c.QueueSize = 0 }},
		{"zero_workers", func(c *runner.Config) { c.Workers = 0 }},
	}
	for _, tc := range cfgChecks {
		t.Run(tc.name, func(t *testing.T) {
			cfg := runner.DefaultConfig()
			tc.tweak(&cfg)
			if _, err := runner.NewLocalProvider(validDeps, cfg, nil); !errors.Is(err, ports.ErrInvalidInput) {
				t.Fatalf("NewLocalProvider(%s) = %v, want ErrInvalidInput", tc.name, err)
			}
		})
	}

	if _, err := runner.NewLocalProvider(runner.Dependencies{}, runner.DefaultConfig(), nil); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("NewLocalProvider(empty deps) = %v, want ErrInvalidInput", err)
	}

	res := runner.Exec(t.Context(), ports.CompiledCommand{Argv: []string{"echo"}}, func(context.Context, ports.LogStreamName, []byte) error { return nil }, runner.WithGraceTimeout(0))
	if !errors.Is(res.Err, ports.ErrInvalidInput) {
		t.Fatalf("Exec(grace=0) err = %v, want ErrInvalidInput", res.Err)
	}
}
