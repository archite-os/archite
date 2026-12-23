package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
)

const (
	DefaultWorktreeTimeout  = 30 * time.Second
	DefaultGraceTimeout     = 5 * time.Second
	DefaultLogFlushInterval = 100 * time.Millisecond
	DefaultMaxLogChunkBytes = ports.MaxLogChunkBytes

	pipeReadBufSize = 32 * 1024
)

type LogSink func(ctx context.Context, stream ports.LogStreamName, data []byte) error

type ExecConfig struct {
	GraceTimeout     time.Duration
	LogFlushInterval time.Duration
	MaxLogChunkBytes int
}

func DefaultExecConfig() ExecConfig {
	return ExecConfig{
		GraceTimeout:     DefaultGraceTimeout,
		LogFlushInterval: DefaultLogFlushInterval,
		MaxLogChunkBytes: DefaultMaxLogChunkBytes,
	}
}

type ExecOption func(*ExecConfig)

func WithGraceTimeout(d time.Duration) ExecOption {
	return func(c *ExecConfig) { c.GraceTimeout = d }
}

func WithLogFlushInterval(d time.Duration) ExecOption {
	return func(c *ExecConfig) { c.LogFlushInterval = d }
}

func WithMaxLogChunkBytes(n int) ExecOption {
	return func(c *ExecConfig) { c.MaxLogChunkBytes = n }
}

type ExecResult struct {
	ExitCode    int32
	HasExitCode bool
	Killed      bool
	Err         error
}

func Exec(ctx context.Context, cmd ports.CompiledCommand, logSink LogSink, opts ...ExecOption) ExecResult {
	cfg := DefaultExecConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if err := validateExecInputs(ctx, cmd, logSink, cfg); err != nil {
		return ExecResult{Err: err}
	}

	env := cmd.Env
	if env == nil {
		env = []string{}
	}

	//nolint:gosec // Argv comes from validated CLIAdapterRegistry.
	execCmd := exec.Command(cmd.Argv[0], cmd.Argv[1:]...)
	execCmd.Dir = cmd.Workdir
	execCmd.Env = env
	configureProcessGroup(execCmd)

	stdoutPipe, err := execCmd.StdoutPipe()
	if err != nil {
		return ExecResult{Err: fmt.Errorf("runner: stdout pipe: %w", err)}
	}
	stderrPipe, err := execCmd.StderrPipe()
	if err != nil {
		return ExecResult{Err: fmt.Errorf("runner: stderr pipe: %w", err)}
	}

	if err := execCmd.Start(); err != nil {
		return ExecResult{Err: fmt.Errorf("runner: start command: %w", err)}
	}

	sinkCtx := context.WithoutCancel(ctx)
	killCtx, killCancel := context.WithCancel(ctx)
	defer killCancel()

	doneCh := make(chan struct{})
	killerDone := make(chan struct{})
	var killed atomic.Bool
	go func() {
		defer close(killerDone)
		select {
		case <-doneCh:
			return
		case <-killCtx.Done():
		}

		killed.Store(true)
		_ = sendGracefulStop(execCmd)

		graceTimer := time.NewTimer(cfg.GraceTimeout)
		defer graceTimer.Stop()
		select {
		case <-doneCh:
			return
		case <-graceTimer.C:
		}

		_ = sendForceKill(execCmd)
	}()

	var pipeWG sync.WaitGroup
	pipeWG.Add(2)
	var outErr, errErr error
	go func() {
		defer pipeWG.Done()
		outErr = drainStream(sinkCtx, stdoutPipe, ports.LogStreamStdout, cfg, logSink, killCancel)
	}()
	go func() {
		defer pipeWG.Done()
		errErr = drainStream(sinkCtx, stderrPipe, ports.LogStreamStderr, cfg, logSink, killCancel)
	}()

	// Wait for pipes to drain before Wait() so StdoutPipe/StderrPipe never deadlock or truncate.
	pipeWG.Wait()
	waitErr := execCmd.Wait()
	close(doneCh)
	<-killerDone

	var exitCode int32
	hasExitCode := execCmd.ProcessState != nil
	if hasExitCode {
		code := execCmd.ProcessState.ExitCode()
		if code < math.MinInt32 {
			code = math.MinInt32
		} else if code > math.MaxInt32 {
			code = math.MaxInt32
		}
		exitCode = int32(code)
	}

	if ctx.Err() != nil {
		return ExecResult{ExitCode: exitCode, HasExitCode: hasExitCode, Killed: killed.Load(), Err: ctx.Err()}
	}
	if outErr != nil {
		return ExecResult{ExitCode: exitCode, HasExitCode: hasExitCode, Killed: killed.Load(), Err: outErr}
	}
	if errErr != nil {
		return ExecResult{ExitCode: exitCode, HasExitCode: hasExitCode, Killed: killed.Load(), Err: errErr}
	}
	if waitErr != nil {
		var exitErr *exec.ExitError
		if errors.As(waitErr, &exitErr) && exitErr.Exited() {
			return ExecResult{ExitCode: exitCode, HasExitCode: hasExitCode, Killed: killed.Load()}
		}
		return ExecResult{ExitCode: exitCode, HasExitCode: hasExitCode, Killed: killed.Load(), Err: waitErr}
	}
	return ExecResult{ExitCode: 0, HasExitCode: hasExitCode}
}

func validateExecInputs(ctx context.Context, cmd ports.CompiledCommand, logSink LogSink, cfg ExecConfig) error {
	if ctx == nil {
		return fmt.Errorf("%w: context must not be nil", ports.ErrInvalidInput)
	}
	if len(cmd.Argv) == 0 || strings.TrimSpace(cmd.Argv[0]) == "" {
		return fmt.Errorf("%w: command argv[0] must not be empty", ports.ErrInvalidInput)
	}
	if logSink == nil {
		return fmt.Errorf("%w: log sink must not be nil", ports.ErrInvalidInput)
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
	return nil
}

func drainStream(
	sinkCtx context.Context,
	r io.Reader,
	stream ports.LogStreamName,
	cfg ExecConfig,
	sink LogSink,
	onSinkErr func(),
) error {
	cw := newChunkWriter(sinkCtx, stream, cfg.MaxLogChunkBytes, cfg.LogFlushInterval, sink)
	scrubber := obs.NewLineScrubbingWriter(cw)

	buf := make([]byte, pipeReadBufSize)
	var writeErr error
	var readErr error

	for {
		n, err := r.Read(buf)
		if n > 0 && writeErr == nil {
			if _, wErr := scrubber.Write(buf[:n]); wErr != nil {
				writeErr = wErr
				if onSinkErr != nil {
					onSinkErr()
				}
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				readErr = err
			}
			break
		}
	}

	closeScrubErr := scrubber.Close()
	closeChunkErr := cw.Close()

	if writeErr != nil {
		return writeErr
	}
	if closeScrubErr != nil {
		return closeScrubErr
	}
	if closeChunkErr != nil {
		return closeChunkErr
	}
	if readErr != nil {
		return fmt.Errorf("runner: read %s: %w", stream, readErr)
	}
	return nil
}

type chunkWriter struct {
	mu            sync.Mutex
	flushMu       sync.Mutex
	ctx           context.Context
	stream        ports.LogStreamName
	maxBytes      int
	flushInterval time.Duration
	sink          LogSink
	buf           []byte
	closed        bool
	err           error
	wakeCh        chan struct{}
	stopCh        chan struct{}
	doneCh        chan struct{}
}

func newChunkWriter(
	ctx context.Context,
	stream ports.LogStreamName,
	maxBytes int,
	flushInterval time.Duration,
	sink LogSink,
) *chunkWriter {
	cw := &chunkWriter{
		ctx:           ctx,
		stream:        stream,
		maxBytes:      maxBytes,
		flushInterval: flushInterval,
		sink:          sink,
		wakeCh:        make(chan struct{}, 1),
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
	go cw.runTimer()
	return cw
}

func (w *chunkWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return 0, errors.New("runner: write on closed chunkWriter")
	}
	if w.err != nil {
		err := w.err
		w.mu.Unlock()
		return 0, err
	}
	wasEmpty := len(w.buf) == 0
	w.buf = append(w.buf, p...)
	needFlush := len(w.buf) >= w.maxBytes
	w.mu.Unlock()

	if wasEmpty {
		select {
		case w.wakeCh <- struct{}{}:
		default:
		}
	}
	if needFlush {
		if err := w.flush(false); err != nil {
			return 0, err
		}
	}
	return len(p), nil
}

func (w *chunkWriter) Close() error {
	w.mu.Lock()
	if w.closed {
		err := w.err
		w.mu.Unlock()
		<-w.doneCh
		return err
	}
	w.closed = true
	w.mu.Unlock()

	close(w.stopCh)
	<-w.doneCh

	if err := w.flush(true); err != nil {
		return err
	}
	w.mu.Lock()
	err := w.err
	w.mu.Unlock()
	return err
}

func (w *chunkWriter) runTimer() {
	defer close(w.doneCh)
	timer := time.NewTimer(w.flushInterval)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timerActive := false
	defer timer.Stop()

	for {
		select {
		case <-w.stopCh:
			return
		case <-w.wakeCh:
			if !timerActive {
				timer.Reset(w.flushInterval)
				timerActive = true
			}
		case <-timer.C:
			timerActive = false
			_ = w.flush(true)
			w.mu.Lock()
			hasMore := len(w.buf) > 0 && w.err == nil && !w.closed
			w.mu.Unlock()
			if hasMore {
				timer.Reset(w.flushInterval)
				timerActive = true
			}
		}
	}
}

func (w *chunkWriter) flush(flushPartial bool) error {
	w.flushMu.Lock()
	defer w.flushMu.Unlock()

	for {
		w.mu.Lock()
		if w.err != nil {
			err := w.err
			w.mu.Unlock()
			return err
		}
		var n int
		if len(w.buf) >= w.maxBytes {
			n = w.maxBytes
		} else if flushPartial && len(w.buf) > 0 {
			n = len(w.buf)
		}
		if n == 0 {
			w.mu.Unlock()
			return nil
		}
		chunk := make([]byte, n)
		copy(chunk, w.buf[:n])
		rem := copy(w.buf, w.buf[n:])
		w.buf = w.buf[:rem]
		w.mu.Unlock()

		if err := w.sink(w.ctx, w.stream, chunk); err != nil {
			w.mu.Lock()
			if w.err == nil {
				w.err = err
			}
			w.mu.Unlock()
			return err
		}
	}
}
