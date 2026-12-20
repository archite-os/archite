//go:build !unix

package grpcserver

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

func ensureSocketDir(sockPath string) error {
	dir := filepath.Dir(sockPath)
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
	return os.MkdirAll(dir, 0o700)
}

func acquireSocketLock(_ string) (*os.File, error) {
	return nil, errors.New("unix socket locking is not supported on this platform")
}
