package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/adapters/storage/sqlite"
	"github.com/archite-os/archite/server/internal/config"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func initE2EGitRepo(t *testing.T) (repoDir string, headSHA string) {
	t.Helper()
	repoDir = t.TempDir()

	runGitCmd := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repoDir
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"),
			"GIT_TERMINAL_PROMPT=0",
			"GIT_CONFIG_NOSYSTEM=1",
			"GIT_CONFIG_GLOBAL=" + os.DevNull,
			"LC_ALL=C",
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}

	runGitCmd("init")
	runGitCmd("config", "user.name", "Archite E2E")
	runGitCmd("config", "user.email", "e2e@archite.local")

	if err := os.WriteFile(filepath.Join(repoDir, "tracked.txt"), []byte("initial\n"), 0o644); err != nil {
		t.Fatalf("write tracked.txt: %v", err)
	}
	runGitCmd("add", "tracked.txt")
	runGitCmd("commit", "-m", "initial commit")
	headSHA = runGitCmd("rev-parse", "HEAD")
	return repoDir, headSHA
}

func setupFakeClaudeAdapter(t *testing.T, scriptBody string) string {
	t.Helper()
	base := t.TempDir()
	binDir := filepath.Join(base, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	claudeBin := filepath.Join(binDir, "claude")
	if err := os.WriteFile(claudeBin, []byte(scriptBody), 0o755); err != nil {
		t.Fatalf("write fake claude: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	adaptersDir := filepath.Join(base, "adapters")
	adapterDir := filepath.Join(adaptersDir, "claude-code-cli")
	if err := os.MkdirAll(adapterDir, 0o755); err != nil {
		t.Fatalf("mkdir adapterDir: %v", err)
	}
	manifest := `id: claude-code-cli
cli_binary: claude
version_regex: '\d+\.\d+\.\d+'
argv_template:
  - "-p"
  - "{{prompt}}"
env_allowlist:
  - PATH
  - HOME
stream_parser:
  event_format: jsonl
  error_signatures:
    - "Error:"
`
	if err := os.WriteFile(filepath.Join(adapterDir, "adapter.yaml"), []byte(manifest), 0o600); err != nil {
		t.Fatalf("write adapter.yaml: %v", err)
	}
	return adaptersDir
}

func startAppForE2E(t *testing.T, cfg config.Config) (Runtime, architev1.ArchiteuthisServiceClient, func()) {
	t.Helper()
	logger := obs.New(obs.Config{Level: slog.LevelError, Writer: io.Discard})

	readyCh := make(chan Runtime, 1)
	ctx, cancel := context.WithCancel(t.Context())
	runErr := make(chan error, 1)
	go func() {
		runErr <- RunWithOptions(ctx, cfg, logger, Options{
			OnReady: func(rt Runtime) { readyCh <- rt },
		})
	}()

	var rt Runtime
	select {
	case rt = <-readyCh:
	case err := <-runErr:
		cancel()
		t.Fatalf("RunWithOptions exited early: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatalf("timed out waiting for app ready")
	}

	waitForSocket(t, cfg.SocketPath, 3*time.Second)

	conn, err := grpc.NewClient("unix://"+cfg.SocketPath, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		cancel()
		waitRunErr(t, runErr)
		t.Fatalf("grpc.NewClient: %v", err)
	}

	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		if cErr := conn.Close(); cErr != nil {
			t.Errorf("conn.Close: %v", cErr)
		}
		cancel()
		waitRunErr(t, runErr)
	}
	t.Cleanup(stop)

	return rt, architev1.NewArchiteuthisServiceClient(conn), stop
}

func waitForRunStatus(
	t *testing.T,
	ctx context.Context,
	client architev1.ArchiteuthisServiceClient,
	runID string,
	want architev1.RunState,
	timeout time.Duration,
) *architev1.RunSummary {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		resp, err := client.GetRunStatus(ctx, &architev1.GetRunStatusRequest{RunId: runID}, grpc.WaitForReady(true))
		if err == nil && resp.GetSummary().GetState() == want {
			return resp.GetSummary()
		}
		if time.Now().After(deadline) {
			if err != nil {
				t.Fatalf("timed out waiting for run %s state %v (last err=%v)", runID, want, err)
			}
			t.Fatalf("timed out waiting for run %s state %v (last state=%v)", runID, want, resp.GetSummary().GetState())
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestRunE2E_StartRunWorktreeDiffAndStreamLogs(t *testing.T) {
	repoDir, headSHA := initE2EGitRepo(t)
	adaptersDir := setupFakeClaudeAdapter(t, `#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "--version" ]]; then
  echo "claude 1.4.2"
  exit 0
fi
printf 'modified by agent\n' > tracked.txt
printf 'hello untracked\n' > new_file.txt
printf 'Authorization: Bearer e2esecret123456\n'
printf 'token=sk-ant-e2e1234567890123\n' >&2
i=0
while [ "$i" -lt 1200 ]; do
  printf 'line-%04d-xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\n' "$i"
  i=$((i + 1))
done
`)

	root := t.TempDir()
	cfg := config.Config{
		Version:         "v0.4.5-e2e",
		SocketPath:      filepath.Join(root, "run", "archite.sock"),
		DataDir:         filepath.Join(root, "data"),
		ShutdownTimeout: 5 * time.Second,
		Outbox: config.OutboxConfig{
			PollInterval:       20 * time.Millisecond,
			PurgeInterval:      time.Hour,
			ReplayRetention:    ports.MinReplayRetention,
			MaxPending:         1024,
			BatchSize:          64,
			RetryBase:          20 * time.Millisecond,
			RetryMax:           time.Second,
			EventBusBufferSize: 64,
		},
		Runner: config.RunnerConfig{
			AdaptersDir:      adaptersDir,
			LogFlushInterval: 20 * time.Millisecond,
		},
	}

	rt, client, _ := startAppForE2E(t, cfg)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	adapterID := "claude-code-cli"
	startResp, err := client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "e2e-start-1",
		ScopeId:        "repo/e2e",
		Objective:      "modify tracked and create untracked",
		AdapterId:      &adapterID,
		RepoPath:       &repoDir,
	}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	runIDStr := startResp.GetRunId()
	runID, err := identity.ParseBinaryUUID(runIDStr)
	if err != nil {
		t.Fatalf("ParseBinaryUUID: %v", err)
	}

	// Follow live logs until terminal EOF.
	followStream, err := client.StreamRunLogs(ctx, &architev1.StreamRunLogsRequest{
		RunId:  runIDStr,
		Follow: true,
	})
	if err != nil {
		t.Fatalf("StreamRunLogs(follow): %v", err)
	}

	var followData []*architev1.RunLogChunk
	var sawEOF bool
	var combined strings.Builder
	var lastSeq int64
	for {
		msg, rErr := followStream.Recv()
		if errors.Is(rErr, io.EOF) {
			break
		}
		if rErr != nil {
			t.Fatalf("followStream.Recv: %v", rErr)
		}
		if msg.GetEof() {
			if sawEOF {
				t.Fatalf("received duplicate EOF frame")
			}
			if msg.GetStream() != "" || len(msg.GetChunk()) != 0 {
				t.Fatalf("EOF frame must be empty, got %+v", msg)
			}
			sawEOF = true
			continue
		}
		if sawEOF {
			t.Fatalf("received chunk after EOF: %+v", msg)
		}
		if msg.GetLogSeq() <= lastSeq {
			t.Fatalf("non-monotonic log_seq: got %d after %d", msg.GetLogSeq(), lastSeq)
		}
		if msg.GetLogSeq() != lastSeq+1 {
			t.Fatalf("gap in log_seq: got %d after %d", msg.GetLogSeq(), lastSeq)
		}
		if len(msg.GetChunk()) > ports.MaxLogChunkBytes {
			t.Fatalf("chunk exceeded 64 KiB: %d", len(msg.GetChunk()))
		}
		if !ports.LogStreamName(msg.GetStream()).Valid() {
			t.Fatalf("invalid stream %q", msg.GetStream())
		}
		lastSeq = msg.GetLogSeq()
		followData = append(followData, msg)
		combined.Write(msg.GetChunk())
	}
	if !sawEOF {
		t.Fatal("follow stream ended without trailing EOF frame")
	}
	if len(followData) < 2 {
		t.Fatalf("expected >= 2 log chunks from large output, got %d", len(followData))
	}

	allLogs := combined.String()
	if strings.Contains(allLogs, "e2esecret123456") || strings.Contains(allLogs, "sk-ant-e2e1234567890123") {
		t.Fatalf("raw secret leaked in StreamRunLogs output")
	}
	if !strings.Contains(allLogs, obs.RedactedSecret) {
		t.Fatalf("expected %s in StreamRunLogs output", obs.RedactedSecret)
	}

	waitForRunStatus(t, ctx, client, runIDStr, architev1.RunState_RUN_STATE_COMPLETED, 5*time.Second)

	summary, err := rt.Store.GetRunSummary(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil {
		t.Fatalf("GetRunSummary: %v", err)
	}
	if summary.BaseRef != "HEAD" || summary.BaseSHA != headSHA {
		t.Fatalf("summary base = (%q, %q), want (\"HEAD\", %q)", summary.BaseRef, summary.BaseSHA, headSHA)
	}

	atts, err := rt.Store.ListAttemptsByRun(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil || len(atts) != 1 || atts[0].State != ports.AttemptStateCompleted {
		t.Fatalf("attempts = (%+v, %v), want 1 COMPLETED", atts, err)
	}

	// Verify worktree Diff / DiffStat includes both tracked and untracked changes.
	diffStat, err := rt.Worktrees.DiffStat(ctx, atts[0].WorktreePath, summary.BaseSHA)
	if err != nil {
		t.Fatalf("Worktrees.DiffStat: %v", err)
	}
	if !strings.Contains(diffStat, "tracked.txt") || !strings.Contains(diffStat, "new_file.txt") {
		t.Fatalf("DiffStat missing expected files:\n%s", diffStat)
	}
	diffOut, err := rt.Worktrees.Diff(ctx, atts[0].WorktreePath, summary.BaseSHA)
	if err != nil {
		t.Fatalf("Worktrees.Diff: %v", err)
	}
	if !strings.Contains(diffOut, "+modified by agent") || !strings.Contains(diffOut, "+hello untracked") {
		t.Fatalf("Diff missing expected hunks:\n%s", diffOut)
	}

	// Verify original developer checkout is completely untouched.
	origTracked, err := os.ReadFile(filepath.Join(repoDir, "tracked.txt"))
	if err != nil || string(origTracked) != "initial\n" {
		t.Fatalf("developer checkout tracked.txt = (%q, %v), want \"initial\\n\"", string(origTracked), err)
	}
	if _, err := os.Stat(filepath.Join(repoDir, "new_file.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("developer checkout unexpectedly contains new_file.txt (err=%v)", err)
	}
	gitStatus := exec.Command("git", "status", "--porcelain")
	gitStatus.Dir = repoDir
	statusOut, err := gitStatus.Output()
	if err != nil || strings.TrimSpace(string(statusOut)) != "" {
		t.Fatalf("developer checkout git status = (%q, %v), want clean", string(statusOut), err)
	}

	// Resume StreamRunLogs(after_log_seq=N, follow=false) and verify exact tail chunks + EOF.
	resumeIdx := len(followData) / 2
	resumeAfterSeq := followData[resumeIdx-1].GetLogSeq()
	resumeStream, err := client.StreamRunLogs(ctx, &architev1.StreamRunLogsRequest{
		RunId:       runIDStr,
		AfterLogSeq: resumeAfterSeq,
		Follow:      false,
	})
	if err != nil {
		t.Fatalf("StreamRunLogs(resume): %v", err)
	}
	var resumedData []*architev1.RunLogChunk
	var resumeSawEOF bool
	for {
		msg, rErr := resumeStream.Recv()
		if errors.Is(rErr, io.EOF) {
			break
		}
		if rErr != nil {
			t.Fatalf("resumeStream.Recv: %v", rErr)
		}
		if msg.GetEof() {
			if msg.GetStream() != "" || len(msg.GetChunk()) != 0 {
				t.Fatalf("resumed EOF frame must be empty, got %+v", msg)
			}
			resumeSawEOF = true
			continue
		}
		resumedData = append(resumedData, msg)
	}
	if !resumeSawEOF {
		t.Fatal("resumed stream missing EOF frame")
	}
	wantTail := followData[resumeIdx:]
	if len(resumedData) != len(wantTail) {
		t.Fatalf("resumed chunks len = %d, want %d", len(resumedData), len(wantTail))
	}
	for i := range wantTail {
		if resumedData[i].GetLogSeq() != wantTail[i].GetLogSeq() ||
			resumedData[i].GetStream() != wantTail[i].GetStream() ||
			string(resumedData[i].GetChunk()) != string(wantTail[i].GetChunk()) {
			t.Fatalf("resumed chunk[%d] mismatch: got seq=%d stream=%s, want seq=%d stream=%s",
				i, resumedData[i].GetLogSeq(), resumedData[i].GetStream(), wantTail[i].GetLogSeq(), wantTail[i].GetStream())
		}
	}
}

func TestRunE2E_CancelRunKillsSIGTERMResistantScript(t *testing.T) {
	repoDir, _ := initE2EGitRepo(t)
	readyFile := filepath.Join(t.TempDir(), "started")
	adaptersDir := setupFakeClaudeAdapter(t, fmt.Sprintf(`#!/usr/bin/env bash
if [[ "${1:-}" == "--version" ]]; then
  echo "claude 1.4.2"
  exit 0
fi
trap '' TERM
touch %q
while true; do
  sleep 1
done
`, readyFile))

	root := t.TempDir()
	cfg := config.Config{
		Version:         "v0.4.5-cancel",
		SocketPath:      filepath.Join(root, "run", "archite.sock"),
		DataDir:         filepath.Join(root, "data"),
		ShutdownTimeout: 5 * time.Second,
		Outbox: config.OutboxConfig{
			PollInterval:    20 * time.Millisecond,
			PurgeInterval:   time.Hour,
			ReplayRetention: ports.MinReplayRetention,
		},
		Runner: config.RunnerConfig{
			AdaptersDir:      adaptersDir,
			GraceTimeout:     100 * time.Millisecond,
			LogFlushInterval: 20 * time.Millisecond,
		},
	}

	rt, client, _ := startAppForE2E(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	adapterID := "claude-code-cli"
	startResp, err := client.StartRun(ctx, &architev1.StartRunRequest{
		IdempotencyKey: "e2e-cancel-1",
		ScopeId:        "repo/cancel",
		Objective:      "hang ignoring SIGTERM",
		AdapterId:      &adapterID,
		RepoPath:       &repoDir,
	}, grpc.WaitForReady(true))
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	runIDStr := startResp.GetRunId()
	runID, err := identity.ParseBinaryUUID(runIDStr)
	if err != nil {
		t.Fatalf("ParseBinaryUUID: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, statErr := os.Stat(readyFile); statErr == nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if _, statErr := os.Stat(readyFile); statErr != nil {
		t.Fatalf("fake CLI did not start: %v", statErr)
	}
	waitForRunStatus(t, ctx, client, runIDStr, architev1.RunState_RUN_STATE_RUNNING, 3*time.Second)

	cancelResp, err := client.CancelRun(ctx, &architev1.CancelRunRequest{
		IdempotencyKey: "e2e-cancel-req",
		RunId:          runIDStr,
		Reason:         "operator aborted",
	})
	if err != nil {
		t.Fatalf("CancelRun: %v", err)
	}
	if cancelResp.GetState() != architev1.RunState_RUN_STATE_CANCELLED {
		t.Fatalf("CancelRun state = %v, want CANCELLED", cancelResp.GetState())
	}

	// Wait for LocalProvider to finish killing process group via SIGKILL, reaping child, and settling attempt+node.
	settleDeadline := time.Now().Add(5 * time.Second)
	for {
		atts, aErr := rt.Store.ListAttemptsByRun(ctx, identity.SoloLocalTenantUUID, runID)
		nodes, nErr := rt.Store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, runID)
		if aErr == nil && nErr == nil &&
			len(atts) == 1 && atts[0].State == ports.AttemptStateCancelled &&
			len(nodes) == 1 && nodes[0].State == ports.NodeStateCancelled {
			break
		}
		if time.Now().After(settleDeadline) {
			t.Fatalf("timed out waiting for attempt+node CANCELLED (atts=%+v aErr=%v nodes=%+v nErr=%v)", atts, aErr, nodes, nErr)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestRunE2E_BootRecoveryMarksOrphanFailedAndDispatchesQueued(t *testing.T) {
	repoDir, _ := initE2EGitRepo(t)
	adaptersDir := setupFakeClaudeAdapter(t, `#!/usr/bin/env bash
if [[ "${1:-}" == "--version" ]]; then
  echo "claude 1.4.2"
  exit 0
fi
printf 'boot-recovered-dispatch\n' > recovered.txt
printf 'dispatched queued run\n'
`)

	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	sockPath := filepath.Join(root, "run", "archite.sock")
	cfg := config.Config{
		Version:         "v0.4.5-recovery",
		SocketPath:      sockPath,
		DataDir:         dataDir,
		ShutdownTimeout: 5 * time.Second,
		Outbox: config.OutboxConfig{
			PollInterval:    20 * time.Millisecond,
			PurgeInterval:   time.Hour,
			ReplayRetention: ports.MinReplayRetention,
		},
		Runner: config.RunnerConfig{
			AdaptersDir:      adaptersDir,
			LogFlushInterval: 20 * time.Millisecond,
		},
	}

	// Boot 1: initialize DB schema cleanly, then shut down before seeding crash state.
	_, _, stop1 := startAppForE2E(t, cfg)
	stop1()

	// Seed orphaned RUNNING run/node/attempt and pre-existing dispatchable QUEUED run.
	db, err := sqlite.Open(t.Context(), filepath.Join(dataDir, "core.db"))
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	store := sqlite.NewControlPlaneStore(db)
	orphanRunID, _ := identity.NewUUIDv7()
	orphanNodeID, _ := identity.NewUUIDv7()
	orphanAttemptID, _ := identity.NewUUIDv7()
	nowUs := time.Now().UTC().UnixMicro()

	if _, err := store.CreateRunSummary(t.Context(), ports.CreateRunSummaryParams{
		TenantID:        identity.SoloLocalTenantUUID,
		RunID:           orphanRunID,
		ScopeID:         "repo/orphan",
		Objective:       "crashed mid-run",
		AdapterID:       "claude-code-cli",
		RepoPath:        repoDir,
		BaseRef:         "HEAD",
		OccurredAtUs:    nowUs,
		ReplayRetention: ports.MinReplayRetention,
	}); err != nil {
		_ = db.Close()
		t.Fatalf("CreateRunSummary orphan: %v", err)
	}
	expectedPending := ports.RunStatusPending
	if _, err := store.AtomicEmit(t.Context(), ports.AtomicEmitParams{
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
		_ = db.Close()
		t.Fatalf("AtomicEmit orphan: %v", err)
	}
	if _, err := store.CreateAttempt(t.Context(), ports.CreateAttemptParams{
		TenantID:     identity.SoloLocalTenantUUID,
		RunID:        orphanRunID,
		NodeID:       orphanNodeID,
		AttemptID:    orphanAttemptID,
		WorktreePath: filepath.Join(dataDir, "workspaces", "orphan-wt"),
		StartedAtUs:  nowUs,
	}); err != nil {
		_ = db.Close()
		t.Fatalf("CreateAttempt orphan: %v", err)
	}

	queuedRunID, _ := identity.NewUUIDv7()
	if _, err := store.CreateRunSummary(t.Context(), ports.CreateRunSummaryParams{
		TenantID:        identity.SoloLocalTenantUUID,
		RunID:           queuedRunID,
		ScopeID:         "repo/queued",
		Objective:       "dispatch on boot",
		AdapterID:       "claude-code-cli",
		RepoPath:        repoDir,
		BaseRef:         "HEAD",
		OccurredAtUs:    nowUs + 1000,
		ReplayRetention: ports.MinReplayRetention,
	}); err != nil {
		_ = db.Close()
		t.Fatalf("CreateRunSummary queued: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close seed: %v", err)
	}

	// Boot 2: restart app.RunWithOptions and verify recovery + queued dispatch.
	rt2, client2, _ := startAppForE2E(t, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	waitForRunStatus(t, ctx, client2, orphanRunID.String(), architev1.RunState_RUN_STATE_FAILED_TERMINAL, 5*time.Second)
	orphanAtt, err := rt2.Store.GetAttempt(ctx, identity.SoloLocalTenantUUID, orphanRunID, orphanNodeID, orphanAttemptID)
	if err != nil || orphanAtt.State != ports.AttemptStateInterrupted {
		t.Fatalf("orphan attempt = (%+v, %v), want INTERRUPTED", orphanAtt, err)
	}
	orphanEvents, err := rt2.Store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       orphanRunID,
		AfterRunSeq: 2,
		Limit:       10,
	})
	if err != nil || len(orphanEvents) != 1 {
		t.Fatalf("orphan ReplayAfter = (%d, %v), want 1 event", len(orphanEvents), err)
	}
	var pb architev1.ServerEvent
	if err := proto.Unmarshal(orphanEvents[0].Payload, &pb); err != nil {
		t.Fatalf("proto.Unmarshal orphan event: %v", err)
	}
	if pb.GetRunState().GetReason() != "INTERRUPTED" {
		t.Fatalf("orphan reason = %q, want INTERRUPTED", pb.GetRunState().GetReason())
	}

	waitForRunStatus(t, ctx, client2, queuedRunID.String(), architev1.RunState_RUN_STATE_COMPLETED, 5*time.Second)
}

func TestRunWithOptions_RunnerConfigValidationAndDefaults(t *testing.T) {
	baseCfg := func(t *testing.T) (config.Config, string, string) {
		t.Helper()
		root := t.TempDir()
		sockDir := filepath.Join(root, "sock")
		dbPath := filepath.Join(root, "db", "core.db")
		return config.Config{
			Version:         "dev",
			SocketPath:      filepath.Join(sockDir, "dev.sock"),
			CoreDBPath:      dbPath,
			ShutdownTimeout: time.Second,
		}, sockDir, dbPath
	}

	cases := []struct {
		name   string
		mutate func(*config.RunnerConfig)
	}{
		{name: "negative_worktree_timeout", mutate: func(c *config.RunnerConfig) { c.WorktreeTimeout = -time.Second }},
		{name: "negative_grace_timeout", mutate: func(c *config.RunnerConfig) { c.GraceTimeout = -time.Second }},
		{name: "negative_stream_send_timeout", mutate: func(c *config.RunnerConfig) { c.StreamSendTimeout = -time.Second }},
		{name: "negative_log_flush_interval", mutate: func(c *config.RunnerConfig) { c.LogFlushInterval = -time.Millisecond }},
		{name: "negative_max_log_chunk_bytes", mutate: func(c *config.RunnerConfig) { c.MaxLogChunkBytes = -1 }},
		{name: "excessive_max_log_chunk_bytes", mutate: func(c *config.RunnerConfig) { c.MaxLogChunkBytes = ports.MaxLogChunkBytes + 1 }},
		{name: "negative_log_retention", mutate: func(c *config.RunnerConfig) { c.LogRetention = -time.Hour }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, sockDir, dbPath := baseCfg(t)
			tc.mutate(&cfg.Runner)

			err := RunWithOptions(t.Context(), cfg, nil, Options{})
			if !errors.Is(err, ports.ErrInvalidInput) {
				t.Fatalf("RunWithOptions err = %v, want ErrInvalidInput", err)
			}
			if _, statErr := os.Stat(dbPath); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("dbPath created despite invalid runner config: %v", statErr)
			}
			if _, statErr := os.Stat(sockDir); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("sockDir created despite invalid runner config: %v", statErr)
			}
		})
	}
}
