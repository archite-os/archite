//go:build unix

package grpcserver

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func ensureSocketDir(sockPath string) error {
	dir := filepath.Dir(sockPath)

	// os.Lstat detect broken symlinks < call MkdirAll.
	if fi, err := os.Lstat(dir); err == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("socket dir %s must not be a symlink", dir)
		}
		if !fi.IsDir() {
			return fmt.Errorf("socket dir %s is not a directory", dir)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("lstat socket dir %s: %w", dir, err)
	}

	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("mkdir socket dir %s: %w", dir, err)
	}

	f, err := os.OpenFile(dir, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0) //nolint:gosec // G304: dir derives from runtime dir
	if err != nil {
		return fmt.Errorf("open socket dir %s: %w", dir, err)
	}
	defer func() { _ = f.Close() }()

	fi, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat socket dir %s: %w", dir, err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("unexpected stat type for socket dir %s", dir)
	}
	if int64(st.Uid) != int64(os.Getuid()) {
		return fmt.Errorf("socket dir %s is owned by uid %d, want %d", dir, st.Uid, os.Getuid())
	}
	if fi.Mode().Perm() != 0o700 {
		if err := f.Chmod(0o700); err != nil { //nolint:gosec // G302: dir needs execute bit (0o700) for owner traversal
			return fmt.Errorf("chmod socket dir %s: %w", dir, err)
		}
	}
	return nil
}

func acquireSocketLock(sockPath string) (*os.File, error) {
	lockPath := sockPath + ".lock"
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600) //nolint:gosec // G304: lockPath derives from runtime dir
	if err != nil {
		return nil, fmt.Errorf("open lock file %s: %w", lockPath, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil { //nolint:gosec // G115: fd fits in int on Unix
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("another archite-server is already running (lock: %s)", lockPath)
		}
		return nil, fmt.Errorf("flock %s: %w", lockPath, err)
	}
	return f, nil
}
