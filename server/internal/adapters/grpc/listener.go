package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
)

// Unix socket with exclusive lock.
// without net.Listener, grpc.Server.GracefulStop will close socket
type Listener struct {
	ln   net.Listener
	path string
	lock *os.File
	once sync.Once
	err  error
}

func Open(ctx context.Context, sockPath string) (*Listener, error) {
	if err := ensureSocketDir(sockPath); err != nil {
		return nil, fmt.Errorf("create socket dir: %w", err)
	}

	lockFile, err := acquireSocketLock(sockPath)
	if err != nil {
		return nil, err
	}

	if fi, err := os.Lstat(sockPath); err == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			_ = lockFile.Close()
			return nil, fmt.Errorf("socket path %s exists and is not a Unix socket", sockPath)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		_ = lockFile.Close()
		return nil, fmt.Errorf("lstat socket %s: %w", sockPath, err)
	}

	if err := os.Remove(sockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		_ = lockFile.Close()
		return nil, fmt.Errorf("remove stale socket: %w", err)
	}

	var lc net.ListenConfig
	lis, err := lc.Listen(ctx, "unix", sockPath)
	if err != nil {
		_ = lockFile.Close()
		return nil, fmt.Errorf("listen unix %s: %w", sockPath, err)
	}

	if err := os.Chmod(sockPath, 0o600); err != nil {
		_ = lis.Close()
		_ = os.Remove(sockPath)
		_ = lockFile.Close()
		return nil, fmt.Errorf("chmod socket %s: %w", sockPath, err)
	}

	return &Listener{
		ln:   lis,
		path: sockPath,
		lock: lockFile,
	}, nil
}

// net.Listener subyacente to pass Server.Serve.
func (l *Listener) NetListener() net.Listener {
	return l.ln
}

// free: listener -> socket -> lock.
func (l *Listener) Close() error {
	l.once.Do(func() {
		var errs []error
		if err := l.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = append(errs, fmt.Errorf("close listener: %w", err))
		}
		if err := os.Remove(l.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("remove socket: %w", err))
		}
		if err := l.lock.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close lock file: %w", err))
		}
		l.err = errors.Join(errs...)
	})
	return l.err
}
