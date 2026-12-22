//go:build !unix

package sqlite

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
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

	return checkDBSiblings(dbPath)
}

func hardenDBFile(dbPath string) error {
	fi, err := os.Lstat(dbPath) //nolint:gosec // G703: dbPath is the validated configured SQLite file path
	if err != nil {
		return fmt.Errorf("lstat sqlite file %s: %w", dbPath, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("sqlite file %s must not be a symlink", dbPath)
	}
	if fi.IsDir() {
		return fmt.Errorf("sqlite file %s must not be a directory", dbPath)
	}
	if fi.Mode().Perm() != 0o600 {
		if err := os.Chmod(dbPath, 0o600); err != nil { //nolint:gosec // G703: dbPath is the validated configured SQLite file path
			return fmt.Errorf("chmod sqlite file %s: %w", dbPath, err)
		}
	}
	return nil
}
