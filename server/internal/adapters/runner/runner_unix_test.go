//go:build unix

package runner_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/adapters/runner"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/protobuf/proto"
)

func waitForPIDFile(t *testing.T, path string, count int, timeout time.Duration) []int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(path)
		if err == nil {
			lines := strings.Fields(string(raw))
			if len(lines) >= count {
				pids := make([]int, 0, count)
				ok := true
				for i := 0; i < count; i++ {
					pid, pErr := strconv.Atoi(lines[i])
					if pErr != nil || pid <= 0 {
						ok = false
						break
					}
					pids = append(pids, pid)
				}
				if ok {
					return pids
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d pids in %s", count, path)
	return nil
}

func assertProcessGone(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		err := syscall.Kill(pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	stat, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	t.Fatalf("process %d still alive/zombie (stat=%q)", pid, string(stat))
}

func TestExec_LargeInterleavedStreamsAndSplitSecretRedaction(t *testing.T) {
	dir := t.TempDir()
	scriptPath := filepath.Join(dir, "emit_large.sh")
	script := `#!/usr/bin/env bash
set -euo pipefail
python3 -c '
import sys, time
pad = "A" * 4080
# Split secrets across raw write boundaries and 4 KiB line flush boundaries.
sys.stdout.write(pad + "sk-ant-")
sys.stdout.flush()
time.sleep(0.005)
sys.stdout.write("1234567890abcdef1234\n")
sys.stdout.flush()

sys.stderr.write("Authorization: Bearer ")
sys.stderr.flush()
time.sleep(0.005)
sys.stderr.write("very-secret-bearer-token-value\n")
sys.stderr.flush()

chunk_out = ("OUT:" + ("x" * 1020) + "\n") * 160
chunk_err = ("ERR:" + ("y" * 1020) + "\n") * 160
for i in range(0, len(chunk_out), 4096):
    sys.stdout.write(chunk_out[i:i+4096])
    sys.stdout.flush()
    sys.stderr.write(chunk_err[i:i+4096])
    sys.stderr.flush()
'
`
	// Fallback pure-bash version if python3 is unavailable; check if python3 exists.
	if _, err := os.Stat("/usr/bin/python3"); err != nil {
		script = `#!/usr/bin/env bash
set -euo pipefail
pad=$(printf 'A%.0s' $(seq 1 4080))
printf '%s' "${pad}sk-ant-"
sleep 0.01
printf '1234567890abcdef1234\n'
printf 'Authorization: Bearer ' >&2
sleep 0.01
printf 'very-secret-bearer-token-value\n' >&2
line_out="OUT:$(printf 'x%.0s' $(seq 1 1020))"
line_err="ERR:$(printf 'y%.0s' $(seq 1 1020))"
for i in $(seq 1 150); do
  printf '%s\n' "$line_out"
  printf '%s\n' "$line_err" >&2
done
`
	}
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}

	var mu sync.Mutex
	var chunks []capturedChunk
	var stdoutBuf, stderrBuf bytes.Buffer

	sink := func(_ context.Context, stream ports.LogStreamName, data []byte) error {
		if len(data) > ports.MaxLogChunkBytes {
			return fmt.Errorf("chunk size %d exceeds max %d", len(data), ports.MaxLogChunkBytes)
		}
		mu.Lock()
		defer mu.Unlock()
		cp := append([]byte(nil), data...)
		chunks = append(chunks, capturedChunk{stream: stream, data: cp})
		switch stream {
		case ports.LogStreamStdout:
			stdoutBuf.Write(cp)
		case ports.LogStreamStderr:
			stderrBuf.Write(cp)
		}
		return nil
	}

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	res := runner.Exec(ctx, ports.CompiledCommand{
		Argv:    []string{scriptPath},
		Env:     []string{"PATH=" + os.Getenv("PATH")},
		Workdir: dir,
	}, sink, runner.WithLogFlushInterval(20*time.Millisecond))

	if res.Err != nil || res.ExitCode != 0 {
		t.Fatalf("Exec = %+v, want ExitCode=0 Err=nil", res)
	}

	outStr := stdoutBuf.String()
	errStr := stderrBuf.String()
	if len(outStr) < 128*1024 || len(errStr) < 128*1024 || len(outStr)+len(errStr) <= 256*1024 {
		t.Fatalf("captured bytes stdout=%d stderr=%d, want >256 KiB total", len(outStr), len(errStr))
	}
	if strings.Contains(outStr, "sk-ant-1234567890abcdef1234") || strings.Contains(outStr, "1234567890abcdef1234") {
		t.Fatalf("stdout leaked split API token")
	}
	if !strings.Contains(outStr, obs.RedactedSecret) {
		t.Fatalf("stdout missing %s", obs.RedactedSecret)
	}
	if strings.Contains(errStr, "very-secret-bearer-token-value") {
		t.Fatalf("stderr leaked split bearer token")
	}
	if !strings.Contains(errStr, obs.RedactedSecret) {
		t.Fatalf("stderr missing %s", obs.RedactedSecret)
	}
}

func TestExec_TimeBasedFlushBeforeExit(t *testing.T) {
	dir := t.TempDir()
	gateFile := filepath.Join(dir, "gate")
	if err := os.WriteFile(gateFile, []byte("wait"), 0o600); err != nil {
		t.Fatalf("write gate: %v", err)
	}

	scriptPath := filepath.Join(dir, "slow.sh")
	script := fmt.Sprintf(`#!/usr/bin/env bash
printf 'early-line\n'
while [ -f %q ]; do
  sleep 0.02
done
`, gateFile)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}

	gotEarly := make(chan string, 4)
	sink := func(_ context.Context, stream ports.LogStreamName, data []byte) error {
		if stream == ports.LogStreamStdout {
			gotEarly <- string(data)
		}
		return nil
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	resCh := make(chan runner.ExecResult, 1)
	go func() {
		resCh <- runner.Exec(ctx, ports.CompiledCommand{
			Argv:    []string{scriptPath},
			Env:     []string{"PATH=" + os.Getenv("PATH")},
			Workdir: dir,
		}, sink, runner.WithLogFlushInterval(20*time.Millisecond))
	}()

	select {
	case chunk := <-gotEarly:
		if !strings.Contains(chunk, "early-line") {
			t.Fatalf("got early chunk %q, want early-line", chunk)
		}
	case <-time.After(2 * time.Second):
		_ = os.Remove(gateFile)
		t.Fatalf("timed out waiting for time-based flush before exit")
	}

	if err := os.Remove(gateFile); err != nil {
		t.Fatalf("remove gate: %v", err)
	}

	res := <-resCh
	if res.Err != nil || res.ExitCode != 0 {
		t.Fatalf("Exec = %+v, want ExitCode=0 Err=nil", res)
	}
}

func TestExec_CancelKillsProcessGroupAndReaps(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "pids")
	scriptPath := filepath.Join(dir, "trap_term.sh")
	script := fmt.Sprintf(`#!/usr/bin/env bash
trap '' TERM
sleep 60 &
child_pid=$!
printf '%%s %%s\n' "$$" "$child_pid" > %q
while true; do
  sleep 0.1
done
`, pidFile)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	resCh := make(chan runner.ExecResult, 1)
	go func() {
		resCh <- runner.Exec(ctx, ports.CompiledCommand{
			Argv:    []string{scriptPath},
			Env:     []string{"PATH=" + os.Getenv("PATH")},
			Workdir: dir,
		}, func(context.Context, ports.LogStreamName, []byte) error { return nil },
			runner.WithGraceTimeout(50*time.Millisecond),
		)
	}()

	pids := waitForPIDFile(t, pidFile, 2, 5*time.Second)
	cancel()

	res := <-resCh
	if !res.Killed || !errors.Is(res.Err, context.Canceled) {
		t.Fatalf("Exec = %+v, want Killed=true Err=context.Canceled", res)
	}
	assertProcessGone(t, pids[0])
	assertProcessGone(t, pids[1])
}

func TestLocalProvider_CancelActive_KillsTrappingScriptAndSettlesWithoutDuplicateRunEvent(t *testing.T) {
	env := setupTestEnv(t, func(cfg *runner.Config) {
		cfg.GraceTimeout = 50 * time.Millisecond
		cfg.LogFlushInterval = 20 * time.Millisecond
	})

	repoDir := t.TempDir()
	pidFile := filepath.Join(repoDir, "pids")
	scriptPath := filepath.Join(repoDir, "hang.sh")
	script := fmt.Sprintf(`#!/usr/bin/env bash
trap '' TERM
sleep 60 &
child_pid=$!
printf '%%s %%s\n' "$$" "$child_pid" > %q
printf 'started-hang\n'
while true; do
  sleep 0.1
done
`, pidFile)
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}
	env.adapters.Register("hang-cli", scriptPath)

	runID := mustCreateQueuedRun(t, env, "hang-cli", repoDir, "main", "hang forever")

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

	pids := waitForPIDFile(t, pidFile, 2, 5*time.Second)

	// Simulate CancelRun gRPC flow: CancelRun commits CANCELLED in SQLite, then CancelActive cancels active ctx.
	now := time.Now().UTC()
	cancelRes, err := env.store.CancelRun(ctx, ports.CancelRunParams{
		TenantID:        identity.SoloLocalTenantUUID,
		RunID:           runID,
		Reason:          "operator aborted",
		OccurredAtUs:    now.UnixMicro(),
		ReplayRetention: ports.MinReplayRetention,
		BuildEvent: func(runSeq int64, prevState ports.RunState) (identity.BinaryUUID, []byte, error) {
			evID, idErr := identity.NewUUIDv7At(now)
			if idErr != nil {
				return identity.BinaryUUID{}, nil, idErr
			}
			raw, mErr := proto.Marshal(&architev1.ServerEvent{
				RunId:            runID.String(),
				EventId:          evID.String(),
				RunSeq:           runSeq,
				OccurredAtUnixUs: now.UnixMicro(),
				Event: &architev1.ServerEvent_RunState{
					RunState: &architev1.RunStateChangedEvent{
						State:         architev1.RunState_RUN_STATE_CANCELLED,
						PreviousState: architev1.RunState_RUN_STATE_RUNNING,
						Reason:        "operator aborted",
					},
				},
			})
			return evID, raw, mErr
		},
	})
	if err != nil {
		t.Fatalf("CancelRun: %v", err)
	}
	if !cancelRes.EventEmitted || cancelRes.State != ports.RunStateCancelled {
		t.Fatalf("CancelRun = %+v, want State=CANCELLED EventEmitted=true", cancelRes)
	}
	env.provider.CancelActive(runID)

	assertProcessGone(t, pids[0])
	assertProcessGone(t, pids[1])

	att := waitForAttemptFinished(t, env.store, runID, 5*time.Second)
	if att.State != ports.AttemptStateCancelled {
		t.Fatalf("attempt.State = %s, want CANCELLED", att.State)
	}

	nodes, err := env.store.ListNodesByRun(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil || len(nodes) != 1 {
		t.Fatalf("ListNodesByRun = (%+v, %v)", nodes, err)
	}
	if nodes[0].State != ports.NodeStateCancelled {
		t.Fatalf("node.State = %s, want cancelled", nodes[0].State)
	}

	events, err := env.store.ReplayAfter(ctx, ports.ReplayAfterParams{
		TenantID:    identity.SoloLocalTenantUUID,
		RunID:       runID,
		AfterRunSeq: 0,
		Limit:       50,
	})
	if err != nil {
		t.Fatalf("ReplayAfter: %v", err)
	}
	cancelledRunEvents := 0
	cancelledNodeEvents := 0
	for _, ev := range events {
		var pb architev1.ServerEvent
		if err := proto.Unmarshal(ev.Payload, &pb); err != nil {
			t.Fatalf("Unmarshal ServerEvent: %v", err)
		}
		if rs := pb.GetRunState(); rs != nil && rs.GetState() == architev1.RunState_RUN_STATE_CANCELLED {
			cancelledRunEvents++
		}
		if ns := pb.GetNodeState(); ns != nil && ns.GetState() == architev1.NodeState_NODE_STATE_CANCELLED {
			cancelledNodeEvents++
		}
	}
	if cancelledRunEvents != 1 {
		t.Fatalf("RunStateChanged(CANCELLED) count = %d, want 1 (no duplicate)", cancelledRunEvents)
	}
	if cancelledNodeEvents != 1 {
		t.Fatalf("NodeStateChanged(CANCELLED) count = %d, want 1", cancelledNodeEvents)
	}
}
