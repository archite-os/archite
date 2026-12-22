//go:build unix

package sqlite

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func ensureStorageDir(dbPath string) error {
	if err := validateDBPath(dbPath); err != nil {
		return err
	}

	dir := filepath.Dir(dbPath)
	if fi, err := os.Lstat(dir); err == nil { //nolint:gosec // G703: dir derives from validated configured dbPath
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("storage dir %s must not be a symlink", dir)
		}
		if !fi.IsDir() {
			return fmt.Errorf("storage dir %s is not a directory", dir)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("lstat storage dir %s: %w", dir, err)
	}

	if err := os.MkdirAll(dir, 0o700); err != nil { //nolint:gosec // G703: dir derives from validated configured dbPath
		return fmt.Errorf("mkdir storage dir %s: %w", dir, err)
	}

	f, err := os.OpenFile(dir, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0) //nolint:gosec // G304: dir derives from validated dbPath
	if err != nil {
		return fmt.Errorf("open storage dir %s: %w", dir, err)
	}
	defer func() { _ = f.Close() }()

	fi, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat storage dir %s: %w", dir, err)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("unexpected stat type for storage dir %s", dir)
	}
	if int64(st.Uid) != int64(os.Getuid()) {
		return fmt.Errorf("storage dir %s is owned by uid %d, want %d", dir, st.Uid, os.Getuid())
	}
	if fi.Mode().Perm() != 0o700 {
		if err := f.Chmod(0o700); err != nil { //nolint:gosec // G302: dir needs execute bit (0o700) for owner traversal
			return fmt.Errorf("chmod storage dir %s: %w", dir, err)
		}
	}

	return checkDBSiblings(dbPath)
}

func hardenDBFile(dbPath string) error {
	f, err := os.OpenFile(dbPath, os.O_RDONLY|syscall.O_NOFOLLOW, 0) //nolint:gosec // G304: dbPath validated before open
	if err != nil {
		return fmt.Errorf("open sqlite file %s for hardening: %w", dbPath, err)
	}
	defer func() { _ = f.Close() }()

	fi, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat sqlite file %s: %w", dbPath, err)
	}
	if fi.IsDir() {
		return fmt.Errorf("sqlite file %s must not be a directory", dbPath)
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("unexpected stat type for sqlite file %s", dbPath)
	}
	if int64(st.Uid) != int64(os.Getuid()) {
		return fmt.Errorf("sqlite file %s is owned by uid %d, want %d", dbPath, st.Uid, os.Getuid())
	}
	if fi.Mode().Perm() != 0o600 {
		if err := f.Chmod(0o600); err != nil {
			return fmt.Errorf("chmod sqlite file %s: %w", dbPath, err)
		}
	}
	return nil
}
