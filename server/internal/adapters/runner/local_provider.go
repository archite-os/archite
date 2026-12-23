package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/protobuf/proto"
)

const (
	DefaultQueueSize = 256
	DefaultWorkers   = 4

	eventTypeRunStateChanged  = "run.state_changed"
	eventTypeNodeStateChanged = "node.state_changed"
	reasonInterrupted         = "INTERRUPTED"
	cleanupTimeout            = 5 * time.Second
	maxReasonBytes            = 1024
)

var _ ports.RunDispatcher = (*LocalProvider)(nil)

type Dependencies struct {
	ControlPlane ports.ControlPlaneStore
	RunControl   ports.RunControlStore
	ExecutionRun ports.ExecutionRunStore
	Attempts     ports.AttemptStore
	Adapters     ports.CLIAdapterRegistry
	Worktrees    ports.WorktreeManager
	Logs         ports.LogStore
}

type Config struct {
	WorktreeTimeout  time.Duration
	GraceTimeout     time.Duration
	LogFlushInterval time.Duration
	MaxLogChunkBytes int
	QueueSize        int
	Workers          int
	Now              func() time.Time
}

func DefaultConfig() Config {
	return Config{
		WorktreeTimeout:  DefaultWorktreeTimeout,
		GraceTimeout:     DefaultGraceTimeout,
		LogFlushInterval: DefaultLogFlushInterval,
		MaxLogChunkBytes: DefaultMaxLogChunkBytes,
		QueueSize:        DefaultQueueSize,
		Workers:          DefaultWorkers,
	}
}

type activeRunEntry struct {
	cancel         context.CancelFunc
	cancelledByAPI atomic.Bool
}

type LocalProvider struct {
	deps   Dependencies
	cfg    Config
	logger *slog.Logger

	queueMu    sync.Mutex
	queue      []identity.BinaryUUID
	pending    map[identity.BinaryUUID]struct{}
	overflowed bool
	notifyCh   chan struct{}

	activeMu sync.Mutex
	active   map[identity.BinaryUUID]*activeRunEntry

	stateMu  sync.Mutex
	started  bool
	workerWG sync.WaitGroup
}

func NewLocalProvider(deps Dependencies, cfg Config, logger *slog.Logger) (*LocalProvider, error) {
	if err := validateDependencies(deps); err != nil {
		return nil, err
	}
	if err := validateConfig(cfg); err != nil {
		return nil, err
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	return &LocalProvider{
		deps:     deps,
		cfg:      cfg,
		logger:   logger,
		pending:  make(map[identity.BinaryUUID]struct{}),
		notifyCh: make(chan struct{}, 1),
		active:   make(map[identity.BinaryUUID]*activeRunEntry),
	}, nil
}

func validateDependencies(deps Dependencies) error {
	switch {
	case deps.ControlPlane == nil:
		return fmt.Errorf("%w: control_plane store must not be nil", ports.ErrInvalidInput)
	case deps.RunControl == nil:
		return fmt.Errorf("%w: run_control store must not be nil", ports.ErrInvalidInput)
	case deps.ExecutionRun == nil:
		return fmt.Errorf("%w: execution_run store must not be nil", ports.ErrInvalidInput)
	case deps.Attempts == nil:
		return fmt.Errorf("%w: attempts store must not be nil", ports.ErrInvalidInput)
	case deps.Adapters == nil:
		return fmt.Errorf("%w: adapters registry must not be nil", ports.ErrInvalidInput)
	case deps.Worktrees == nil:
		return fmt.Errorf("%w: worktrees manager must not be nil", ports.ErrInvalidInput)
	case deps.Logs == nil:
		return fmt.Errorf("%w: log store must not be nil", ports.ErrInvalidInput)
	default:
		return nil
	}
}

func validateConfig(cfg Config) error {
	if cfg.WorktreeTimeout <= 0 {
		return fmt.Errorf("%w: worktree_timeout must be > 0", ports.ErrInvalidInput)
	}
	if cfg.GraceTimeout <= 0 {
		return fmt.Errorf("%w: grace_timeout must be > 0", ports.ErrInvalidInput)
	}
	if cfg.LogFlushInterval <= 0 {
		return fmt.Errorf("%w: log_flush_interval must be > 0", ports.ErrInvalidInput)
	}
	if cfg.MaxLogChunkBytes <= 0 || cfg.MaxLogChunkBytes > ports.MaxLogChunkBytes {
		return fmt.Errorf("%w: max_log_chunk_bytes must be in [1, %d]", ports.ErrInvalidInput, ports.MaxLogChunkBytes)
	}
	if cfg.QueueSize <= 0 {
		return fmt.Errorf("%w: queue_size must be > 0", ports.ErrInvalidInput)
	}
	if cfg.Workers <= 0 {
		return fmt.Errorf("%w: workers must be > 0", ports.ErrInvalidInput)
	}
	return nil
}

func (p *LocalProvider) Recover(ctx context.Context) error {
	if p == nil {
		return errors.New("runner: LocalProvider must not be nil")
	}
	if ctx == nil {
		return fmt.Errorf("%w: context must not be nil", ports.ErrInvalidInput)
	}

	orphanedAttempts, err := p.deps.Attempts.ListOrphanedRunningAttempts(ctx)
	if err != nil {
		return fmt.Errorf("runner: list orphaned attempts: %w", err)
	}
	nowUs := p.nowUs()
	for _, att := range orphanedAttempts {
		if _, err := p.deps.Attempts.FinishAttempt(ctx, ports.FinishAttemptParams{
			TenantID:  att.TenantID,
			RunID:     att.RunID,
			NodeID:    att.NodeID,
			AttemptID: att.AttemptID,
			State:     ports.AttemptStateInterrupted,
			EndedAtUs: nowUs,
		}); err != nil && !errors.Is(err, ports.ErrConflict) {
			return fmt.Errorf("runner: finish orphaned attempt %s: %w", att.AttemptID, err)
		}
	}

	orphanedRuns, err := p.deps.ExecutionRun.ListOrphanedRunningRuns(ctx)
	if err != nil {
		return fmt.Errorf("runner: list orphaned runs: %w", err)
	}
	for _, r := range orphanedRuns {
		if err := p.recoverOrphanedRun(ctx, r); err != nil {
			return err
		}
	}

	queuedRuns, err := p.deps.ExecutionRun.ListQueuedDispatchableRuns(ctx)
	if err != nil {
		return fmt.Errorf("runner: list queued dispatchable runs: %w", err)
	}
	for _, r := range queuedRuns {
		p.Wakeup(r.RunID)
	}
	return nil
}

func (p *LocalProvider) recoverOrphanedRun(ctx context.Context, r ports.RunSummary) error {
	nodes, err := p.deps.ControlPlane.ListNodesByRun(ctx, r.TenantID, r.RunID)
	if err != nil {
		return fmt.Errorf("runner: list nodes for orphaned run %s: %w", r.RunID, err)
	}

	activeNodes := make([]ports.Node, 0, len(nodes))
	for _, n := range nodes {
		if n.State == ports.NodeStateRunning || n.State == ports.NodeStatePending {
			activeNodes = append(activeNodes, n)
		}
	}

	for i := 0; i < len(activeNodes)-1; i++ {
		if err := p.emitNodeState(ctx, r.TenantID, r.RunID, activeNodes[i].NodeID, ports.NodeStateFailed, activeNodes[i].InfraRetries); err != nil {
			return fmt.Errorf("runner: fail orphaned node %s: %w", activeNodes[i].NodeID, err)
		}
	}

	var nodeMut *ports.NodeMutation
	if len(activeNodes) > 0 {
		last := activeNodes[len(activeNodes)-1]
		nodeMut = &ports.NodeMutation{
			NodeID:       last.NodeID,
			State:        ports.NodeStateFailed,
			InfraRetries: last.InfraRetries,
		}
	}

	now := p.now()
	nowUs := now.UnixMicro()
	eventID, err := identity.NewUUIDv7At(now)
	if err != nil {
		return fmt.Errorf("runner: generate recovery event_id: %w", err)
	}
	evBytes, err := marshalRunStateEvent(r.RunID, eventID, nowUs, ports.RunStateFailedTerminal, r.State, reasonInterrupted)
	if err != nil {
		return err
	}

	expectedRunning := ports.RunStatusRunning
	_, err = p.deps.ControlPlane.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:         r.TenantID,
		RunID:            r.RunID,
		EventID:          eventID,
		EventType:        eventTypeRunStateChanged,
		Payload:          evBytes,
		ServerEventBytes: evBytes,
		OccurredAtUs:     nowUs,
		Critical:         true,
		Run: &ports.RunMutation{
			Status:         ports.RunStatusFailed,
			ExpectedStatus: &expectedRunning,
			RunState:       ports.RunStateFailedTerminal,
		},
		Node: nodeMut,
	})
	if err != nil && !errors.Is(err, ports.ErrConflict) {
		return fmt.Errorf("runner: fail orphaned run %s: %w", r.RunID, err)
	}
	return nil
}

func (p *LocalProvider) Start(ctx context.Context) error {
	if p == nil {
		return errors.New("runner: LocalProvider must not be nil")
	}
	if ctx == nil {
		return fmt.Errorf("%w: context must not be nil", ports.ErrInvalidInput)
	}

	p.stateMu.Lock()
	if p.started {
		p.stateMu.Unlock()
		return errors.New("runner: LocalProvider already started")
	}
	if err := p.Recover(ctx); err != nil {
		p.stateMu.Unlock()
		return err
	}
	p.started = true
	p.workerWG.Add(p.cfg.Workers)
	for i := 0; i < p.cfg.Workers; i++ {
		go func() {
			defer p.workerWG.Done()
			p.workerLoop(ctx)
		}()
	}
	p.stateMu.Unlock()
	return nil
}

func (p *LocalProvider) Wait() {
	if p == nil {
		return
	}
	p.workerWG.Wait()
}

func (p *LocalProvider) Run(ctx context.Context) error {
	if err := p.Start(ctx); err != nil {
		return err
	}
	p.Wait()
	return nil
}

func (p *LocalProvider) Wakeup(runID identity.BinaryUUID) {
	if p == nil || runID.IsZero() {
		return
	}
	p.queueMu.Lock()
	if _, exists := p.pending[runID]; exists {
		p.queueMu.Unlock()
		return
	}
	if len(p.queue) >= p.cfg.QueueSize {
		p.overflowed = true
		p.queueMu.Unlock()
		p.logger.Warn("runner wakeup queue full; deferring dispatch to rescan", "run_id", runID.String())
		return
	}
	p.pending[runID] = struct{}{}
	p.queue = append(p.queue, runID)
	p.queueMu.Unlock()

	p.signalWorker()
}

func (p *LocalProvider) CancelActive(runID identity.BinaryUUID) {
	if p == nil || runID.IsZero() {
		return
	}
	p.activeMu.Lock()
	entry, ok := p.active[runID]
	if ok {
		entry.cancelledByAPI.Store(true)
	}
	p.activeMu.Unlock()
	if ok {
		entry.cancel()
	}
}

func (p *LocalProvider) signalWorker() {
	select {
	case p.notifyCh <- struct{}{}:
	default:
	}
}

func (p *LocalProvider) workerLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		runID, ok := p.popNext(ctx)
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-p.notifyCh:
				continue
			}
		}
		p.executeRun(ctx, runID)
	}
}

func (p *LocalProvider) popNext(ctx context.Context) (identity.BinaryUUID, bool) {
	p.queueMu.Lock()
	if len(p.queue) == 0 {
		overflowed := p.overflowed
		p.overflowed = false
		p.queueMu.Unlock()
		if !overflowed {
			return identity.BinaryUUID{}, false
		}
		p.refillFromStore(ctx)
		p.queueMu.Lock()
		if len(p.queue) == 0 {
			p.queueMu.Unlock()
			return identity.BinaryUUID{}, false
		}
	}

	runID := p.queue[0]
	p.queue[0] = identity.BinaryUUID{}
	p.queue = p.queue[1:]
	if len(p.queue) == 0 {
		p.queue = nil
	}
	delete(p.pending, runID)
	moreQueued := len(p.queue) > 0
	needRefill := p.overflowed && len(p.queue) < p.cfg.QueueSize/2
	if needRefill {
		p.overflowed = false
	}
	p.queueMu.Unlock()

	if needRefill {
		p.refillFromStore(ctx)
	}
	if moreQueued {
		p.signalWorker()
	}
	return runID, true
}

func (p *LocalProvider) refillFromStore(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	queuedRuns, err := p.deps.ExecutionRun.ListQueuedDispatchableRuns(ctx)
	if err != nil {
		p.logger.Warn("runner queue refill failed", "err", err)
		return
	}
	for _, r := range queuedRuns {
		p.Wakeup(r.RunID)
	}
}

func (p *LocalProvider) executeRun(workerCtx context.Context, runID identity.BinaryUUID) {
	summary, dispatchable, err := p.lookupDispatchableRun(workerCtx, runID)
	if err != nil {
		if workerCtx.Err() == nil {
			p.logger.Error("runner lookup queued run failed", "run_id", runID.String(), "err", err)
		}
		return
	}
	if !dispatchable {
		return
	}

	runCtx, runCancel := context.WithCancel(workerCtx)
	entry := &activeRunEntry{cancel: runCancel}
	p.activeMu.Lock()
	p.active[runID] = entry
	p.activeMu.Unlock()
	defer func() {
		p.activeMu.Lock()
		if cur, ok := p.active[runID]; ok && cur == entry {
			delete(p.active, runID)
		}
		p.activeMu.Unlock()
		runCancel()
	}()

	now := p.now()
	nowUs := now.UnixMicro()
	nodeID, err := identity.NewUUIDv7At(now)
	if err != nil {
		p.logger.Error("runner generate node_id failed", "run_id", runID.String(), "err", err)
		return
	}
	claimEventID, err := identity.NewUUIDv7At(now)
	if err != nil {
		p.logger.Error("runner generate claim event_id failed", "run_id", runID.String(), "err", err)
		return
	}
	claimBytes, err := marshalRunStateEvent(summary.RunID, claimEventID, nowUs, ports.RunStateRunning, ports.RunStateQueued, "")
	if err != nil {
		p.logger.Error("runner marshal claim event failed", "run_id", runID.String(), "err", err)
		return
	}

	expectedPending := ports.RunStatusPending
	if _, err := p.deps.ControlPlane.AtomicEmit(runCtx, ports.AtomicEmitParams{
		TenantID:         summary.TenantID,
		RunID:            summary.RunID,
		EventID:          claimEventID,
		EventType:        eventTypeRunStateChanged,
		Payload:          claimBytes,
		ServerEventBytes: claimBytes,
		OccurredAtUs:     nowUs,
		Critical:         true,
		Run: &ports.RunMutation{
			Status:         ports.RunStatusRunning,
			ExpectedStatus: &expectedPending,
			RunState:       ports.RunStateRunning,
		},
		Node: &ports.NodeMutation{
			NodeID: nodeID,
			State:  ports.NodeStateRunning,
		},
	}); err != nil {
		if !errors.Is(err, ports.ErrConflict) && !errors.Is(err, ports.ErrNotFound) && runCtx.Err() == nil {
			p.logger.Error("runner claim run failed", "run_id", runID.String(), "err", err)
		}
		return
	}

	var attemptID identity.BinaryUUID
	var attemptCreated bool
	var exitCodePtr *int32

	wsCtx, wsCancel := context.WithTimeout(runCtx, p.cfg.WorktreeTimeout)
	wt, err := p.deps.Worktrees.CreateWorktree(wsCtx, summary.RepoPath, summary.RunID, summary.BaseRef)
	wsCancel()
	if err != nil {
		p.settleRun(workerCtx, entry, summary, nodeID, attemptID, false, nil, true, err.Error())
		return
	}

	baseSHACtx, baseSHACancel := context.WithTimeout(context.WithoutCancel(runCtx), cleanupTimeout)
	err = p.deps.ExecutionRun.SetRunBaseSHA(baseSHACtx, summary.TenantID, summary.RunID, wt.BaseSHA, p.nowUs())
	baseSHACancel()
	if err != nil {
		p.settleRun(workerCtx, entry, summary, nodeID, attemptID, false, nil, true, err.Error())
		return
	}

	attemptID, err = identity.NewUUIDv7At(p.now())
	if err != nil {
		p.settleRun(workerCtx, entry, summary, nodeID, attemptID, false, nil, true, err.Error())
		return
	}

	attCtx, attCancel := context.WithTimeout(context.WithoutCancel(runCtx), cleanupTimeout)
	_, err = p.deps.Attempts.CreateAttempt(attCtx, ports.CreateAttemptParams{
		TenantID:     summary.TenantID,
		RunID:        summary.RunID,
		NodeID:       nodeID,
		AttemptID:    attemptID,
		WorktreePath: wt.Path,
		StartedAtUs:  p.nowUs(),
	})
	attCancel()
	if err != nil {
		p.settleRun(workerCtx, entry, summary, nodeID, attemptID, false, nil, true, err.Error())
		return
	}
	attemptCreated = true

	if err := p.deps.Adapters.VerifyBinary(runCtx, summary.AdapterID); err != nil {
		p.settleRun(workerCtx, entry, summary, nodeID, attemptID, attemptCreated, nil, true, err.Error())
		return
	}

	compiledCmd, err := p.deps.Adapters.Compile(runCtx, summary.AdapterID, ports.AdapterExecRequest{
		Prompt:       summary.Objective,
		WorktreePath: wt.Path,
	})
	if err != nil {
		p.settleRun(workerCtx, entry, summary, nodeID, attemptID, attemptCreated, nil, true, err.Error())
		return
	}
	if strings.TrimSpace(compiledCmd.Workdir) == "" {
		compiledCmd.Workdir = wt.Path
	}

	logSink := func(sinkCtx context.Context, stream ports.LogStreamName, data []byte) error {
		_, putErr := p.deps.Logs.PutChunk(sinkCtx, ports.LogChunk{
			TenantID:    summary.TenantID,
			RunID:       summary.RunID,
			NodeID:      nodeID,
			AttemptID:   attemptID,
			Stream:      stream,
			Data:        data,
			CreatedAtUs: p.nowUs(),
		})
		return putErr
	}

	res := Exec(runCtx, compiledCmd, logSink,
		WithGraceTimeout(p.cfg.GraceTimeout),
		WithLogFlushInterval(p.cfg.LogFlushInterval),
		WithMaxLogChunkBytes(p.cfg.MaxLogChunkBytes),
	)
	if res.HasExitCode {
		code := res.ExitCode
		exitCodePtr = &code
	}

	runFailed := res.Err != nil || res.ExitCode != 0
	var failReason string
	switch {
	case res.Err != nil:
		failReason = res.Err.Error()
	case res.ExitCode != 0:
		failReason = fmt.Sprintf("command exited with code %d", res.ExitCode)
	}

	p.settleRun(workerCtx, entry, summary, nodeID, attemptID, attemptCreated, exitCodePtr, runFailed, failReason)
}

func (p *LocalProvider) settleRun(
	workerCtx context.Context,
	entry *activeRunEntry,
	summary ports.RunSummary,
	nodeID identity.BinaryUUID,
	attemptID identity.BinaryUUID,
	attemptCreated bool,
	exitCode *int32,
	runFailed bool,
	failReason string,
) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(workerCtx), cleanupTimeout)
	defer cancel()

	// CancelRun already committed RUN_STATE_CANCELLED; never emit a duplicate RunStateChangedEvent.
	if entry.cancelledByAPI.Load() {
		p.settleCancelled(cleanupCtx, summary.TenantID, summary.RunID, nodeID, attemptID, attemptCreated, exitCode)
		return
	}

	if workerCtx.Err() != nil {
		err := p.emitRunTerminal(cleanupCtx, summary.TenantID, summary.RunID, nodeID, ports.RunStatusFailed, ports.RunStateFailedTerminal, ports.NodeStateFailed, reasonInterrupted)
		if errors.Is(err, ports.ErrConflict) {
			p.settleCancelled(cleanupCtx, summary.TenantID, summary.RunID, nodeID, attemptID, attemptCreated, exitCode)
			return
		}
		if err != nil {
			p.logger.Error("runner settle interrupted run failed", "run_id", summary.RunID.String(), "err", err)
		}
		p.finishAttemptBestEffort(cleanupCtx, summary.TenantID, summary.RunID, nodeID, attemptID, attemptCreated, ports.AttemptStateInterrupted, exitCode)
		return
	}

	targetStatus := ports.RunStatusCompleted
	targetRunState := ports.RunStateCompleted
	targetNodeState := ports.NodeStateCompleted
	targetAttemptState := ports.AttemptStateCompleted
	reason := ""
	if runFailed {
		targetStatus = ports.RunStatusFailed
		targetRunState = ports.RunStateFailedTerminal
		targetNodeState = ports.NodeStateFailed
		targetAttemptState = ports.AttemptStateFailed
		reason = truncateReason(failReason)
	}

	err := p.emitRunTerminal(cleanupCtx, summary.TenantID, summary.RunID, nodeID, targetStatus, targetRunState, targetNodeState, reason)
	if errors.Is(err, ports.ErrConflict) {
		p.settleCancelled(cleanupCtx, summary.TenantID, summary.RunID, nodeID, attemptID, attemptCreated, exitCode)
		return
	}
	if err != nil {
		p.logger.Error("runner settle terminal run failed", "run_id", summary.RunID.String(), "err", err)
	}
	p.finishAttemptBestEffort(cleanupCtx, summary.TenantID, summary.RunID, nodeID, attemptID, attemptCreated, targetAttemptState, exitCode)
}

func (p *LocalProvider) settleCancelled(
	ctx context.Context,
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
	nodeID identity.BinaryUUID,
	attemptID identity.BinaryUUID,
	attemptCreated bool,
	exitCode *int32,
) {
	// Settle node before attempt so observers never see terminal attempt with running node.
	if err := p.emitNodeState(ctx, tenantID, runID, nodeID, ports.NodeStateCancelled, 0); err != nil {
		p.logger.Error("runner settle cancelled node failed", "run_id", runID.String(), "err", err)
	}
	p.finishAttemptBestEffort(ctx, tenantID, runID, nodeID, attemptID, attemptCreated, ports.AttemptStateCancelled, exitCode)
}

func (p *LocalProvider) emitRunTerminal(
	ctx context.Context,
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
	nodeID identity.BinaryUUID,
	targetStatus ports.RunStatus,
	targetRunState ports.RunState,
	targetNodeState ports.NodeState,
	reason string,
) error {
	now := p.now()
	nowUs := now.UnixMicro()
	eventID, err := identity.NewUUIDv7At(now)
	if err != nil {
		return err
	}
	evBytes, err := marshalRunStateEvent(runID, eventID, nowUs, targetRunState, ports.RunStateRunning, reason)
	if err != nil {
		return err
	}
	expectedRunning := ports.RunStatusRunning
	_, err = p.deps.ControlPlane.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:         tenantID,
		RunID:            runID,
		EventID:          eventID,
		EventType:        eventTypeRunStateChanged,
		Payload:          evBytes,
		ServerEventBytes: evBytes,
		OccurredAtUs:     nowUs,
		Critical:         true,
		Run: &ports.RunMutation{
			Status:         targetStatus,
			ExpectedStatus: &expectedRunning,
			RunState:       targetRunState,
		},
		Node: &ports.NodeMutation{
			NodeID: nodeID,
			State:  targetNodeState,
		},
	})
	return err
}

func (p *LocalProvider) emitNodeState(
	ctx context.Context,
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
	nodeID identity.BinaryUUID,
	state ports.NodeState,
	infraRetries int64,
) error {
	now := p.now()
	nowUs := now.UnixMicro()
	eventID, err := identity.NewUUIDv7At(now)
	if err != nil {
		return err
	}
	evBytes, err := marshalNodeStateEvent(runID, eventID, nowUs, nodeID, state, infraRetries)
	if err != nil {
		return err
	}
	_, err = p.deps.ControlPlane.AtomicEmit(ctx, ports.AtomicEmitParams{
		TenantID:         tenantID,
		RunID:            runID,
		EventID:          eventID,
		EventType:        eventTypeNodeStateChanged,
		Payload:          evBytes,
		ServerEventBytes: evBytes,
		OccurredAtUs:     nowUs,
		Critical:         true,
		Run:              nil,
		Node: &ports.NodeMutation{
			NodeID:       nodeID,
			State:        state,
			InfraRetries: infraRetries,
		},
	})
	return err
}

func (p *LocalProvider) finishAttemptBestEffort(
	ctx context.Context,
	tenantID identity.TenantID,
	runID identity.BinaryUUID,
	nodeID identity.BinaryUUID,
	attemptID identity.BinaryUUID,
	attemptCreated bool,
	state ports.AttemptState,
	exitCode *int32,
) {
	if !attemptCreated {
		return
	}
	if _, err := p.deps.Attempts.FinishAttempt(ctx, ports.FinishAttemptParams{
		TenantID:  tenantID,
		RunID:     runID,
		NodeID:    nodeID,
		AttemptID: attemptID,
		State:     state,
		ExitCode:  exitCode,
		EndedAtUs: p.nowUs(),
	}); err != nil && !errors.Is(err, ports.ErrConflict) {
		p.logger.Error("runner finish attempt failed", "run_id", runID.String(), "attempt_id", attemptID.String(), "err", err)
	}
}

func (p *LocalProvider) lookupDispatchableRun(ctx context.Context, runID identity.BinaryUUID) (ports.RunSummary, bool, error) {
	summary, err := p.deps.RunControl.GetRunSummary(ctx, identity.SoloLocalTenantUUID, runID)
	if err != nil {
		if !errors.Is(err, ports.ErrNotFound) {
			return ports.RunSummary{}, false, err
		}
		queued, listErr := p.deps.ExecutionRun.ListQueuedDispatchableRuns(ctx)
		if listErr != nil {
			return ports.RunSummary{}, false, listErr
		}
		found := false
		for _, r := range queued {
			if r.RunID == runID {
				summary = r
				found = true
				break
			}
		}
		if !found {
			return ports.RunSummary{}, false, nil
		}
	}

	if summary.State != ports.RunStateQueued {
		return ports.RunSummary{}, false, nil
	}
	if strings.TrimSpace(summary.AdapterID) == "" || strings.TrimSpace(summary.RepoPath) == "" {
		return ports.RunSummary{}, false, nil
	}
	return summary, true, nil
}

func (p *LocalProvider) now() time.Time {
	t := p.cfg.Now().UTC()
	if t.UnixMicro() <= 0 {
		return time.Now().UTC()
	}
	return t
}

func (p *LocalProvider) nowUs() int64 {
	return p.now().UnixMicro()
}

func marshalRunStateEvent(
	runID identity.BinaryUUID,
	eventID identity.BinaryUUID,
	occurredAtUs int64,
	state ports.RunState,
	prevState ports.RunState,
	reason string,
) ([]byte, error) {
	ev := &architev1.ServerEvent{
		RunId:            runID.String(),
		EventId:          eventID.String(),
		OccurredAtUnixUs: occurredAtUs,
		Event: &architev1.ServerEvent_RunState{
			RunState: &architev1.RunStateChangedEvent{
				State:         toProtoRunState(state),
				PreviousState: toProtoRunState(prevState),
				Reason:        reason,
			},
		},
	}
	return proto.Marshal(ev)
}

func marshalNodeStateEvent(
	runID identity.BinaryUUID,
	eventID identity.BinaryUUID,
	occurredAtUs int64,
	nodeID identity.BinaryUUID,
	state ports.NodeState,
	infraRetries int64,
) ([]byte, error) {
	var retries int32
	if infraRetries > 0 && infraRetries <= int64(int32(^uint32(0)>>1)) {
		retries = int32(infraRetries)
	}
	ev := &architev1.ServerEvent{
		RunId:            runID.String(),
		EventId:          eventID.String(),
		OccurredAtUnixUs: occurredAtUs,
		Event: &architev1.ServerEvent_NodeState{
			NodeState: &architev1.NodeStateChangedEvent{
				NodeId:       nodeID.String(),
				State:        toProtoNodeState(state),
				InfraRetries: retries,
			},
		},
	}
	return proto.Marshal(ev)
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

func truncateReason(s string) string {
	if len(s) <= maxReasonBytes {
		return s
	}
	const suffix = "..."
	limit := maxReasonBytes - len(suffix)
	for limit > 0 && !utf8.RuneStart(s[limit]) {
		limit--
	}
	return s[:limit] + suffix
}
