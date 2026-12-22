//go:build unix

package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestOpenEnforcesDir0700AndFile0600(t *testing.T) {
	t.Run("hardens existing dir and db file", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "storage")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatalf("chmod dir: %v", err)
		}

		dbPath := filepath.Join(dir, "core.db")
		if err := os.WriteFile(dbPath, nil, 0o644); err != nil {
			t.Fatalf("write empty file: %v", err)
		}
		if err := os.Chmod(dbPath, 0o644); err != nil {
			t.Fatalf("chmod db: %v", err)
		}

		db, err := Open(context.Background(), dbPath)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()

		assertPerm(t, dir, 0o700)
		assertPerm(t, dbPath, 0o600)
	})

	t.Run("creates missing dirs with 0700 and fresh db with 0600", func(t *testing.T) {
		old := syscall.Umask(0o022)
		defer syscall.Umask(old)

		base := t.TempDir()
		parent := filepath.Join(base, "nonexistent")
		dir := filepath.Join(parent, "storage")
		dbPath := filepath.Join(dir, "core.db")

		db, err := Open(context.Background(), dbPath)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()

		assertPerm(t, parent, 0o700)
		assertPerm(t, dir, 0o700)
		assertPerm(t, dbPath, 0o600)
	})

	t.Run("wal and shm siblings have 0600 after write", func(t *testing.T) {
		old := syscall.Umask(0o022)
		defer syscall.Umask(old)

		base := t.TempDir()
		dbPath := filepath.Join(base, "storage", "core.db")

		db, err := Open(context.Background(), dbPath)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()

		var mode string
		if err := db.Reader().QueryRowContext(
			context.Background(), `PRAGMA journal_mode`,
		).Scan(&mode); err != nil {
			t.Fatalf("PRAGMA journal_mode: %v", err)
		}
		if mode != "wal" {
			t.Fatalf("journal_mode = %q, want %q", mode, "wal")
		}

		if err := db.WithWriteTx(context.Background(), func(ctx context.Context, tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, `CREATE TABLE t (id INTEGER PRIMARY KEY)`); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, `INSERT INTO t DEFAULT VALUES`)
			return err
		}); err != nil {
			t.Fatalf("WithWriteTx: %v", err)
		}

		walPath := dbPath + "-wal"
		if _, err := os.Stat(walPath); err != nil {
			t.Fatalf("expected -wal to exist in WAL mode, stat err = %v", err)
		}
		assertPerm(t, walPath, 0o600)

		shmPath := dbPath + "-shm"
		if _, err := os.Stat(shmPath); err != nil {
			t.Logf("-shm not present after write; skipping perm check: %v", err)
		} else {
			assertPerm(t, shmPath, 0o600)
		}
	})
}

func TestCloseIdempotent(t *testing.T) {
	base := t.TempDir()
	dbPath := filepath.Join(base, "storage", "core.db")

	db, err := Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("second Close (idempotent): %v", err)
	}
}

func TestOpenRejectsSymlinksAndNonFiles(t *testing.T) {
	t.Run("storage dir is symlink", func(t *testing.T) {
		base := t.TempDir()
		realDir := filepath.Join(base, "real")
		if err := os.MkdirAll(realDir, 0o700); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		linkDir := filepath.Join(base, "linkdir")
		if err := os.Symlink(realDir, linkDir); err != nil {
			t.Fatalf("symlink: %v", err)
		}

		db, err := Open(context.Background(), filepath.Join(linkDir, "core.db"))
		if err == nil {
			_ = db.Close()
			t.Fatal("expected Open to reject symlinked storage directory")
		}
	})

	t.Run("db file is symlink", func(t *testing.T) {
		base := t.TempDir()
		target := filepath.Join(base, "target.db")
		if err := os.WriteFile(target, nil, 0o600); err != nil {
			t.Fatalf("write target: %v", err)
		}
		dbPath := filepath.Join(base, "core.db")
		if err := os.Symlink(target, dbPath); err != nil {
			t.Fatalf("symlink: %v", err)
		}

		db, err := Open(context.Background(), dbPath)
		if err == nil {
			_ = db.Close()
			t.Fatal("expected Open to reject symlinked db file")
		}
	})

	// -wal and -shm are checked by checkDBSiblings. -journal is NOT checked:
	// this subtest will FAIL until checkDBSiblings is extended to include it
	// (defensive hardening against rollback-journal symlink redirection).
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		t.Run(suffix+" sibling is symlink", func(t *testing.T) {
			base := t.TempDir()
			target := filepath.Join(base, "evil"+suffix)
			if err := os.WriteFile(target, nil, 0o600); err != nil {
				t.Fatalf("write target: %v", err)
			}
			dbPath := filepath.Join(base, "core.db")
			if err := os.Symlink(target, dbPath+suffix); err != nil {
				t.Fatalf("symlink: %v", err)
			}

			db, err := Open(context.Background(), dbPath)
			if err == nil {
				_ = db.Close()
				t.Fatalf("expected Open to reject symlinked %s file", suffix)
			}
		})
	}

	t.Run("db path is directory", func(t *testing.T) {
		base := t.TempDir()
		dbPath := filepath.Join(base, "core.db")
		if err := os.MkdirAll(dbPath, 0o700); err != nil {
			t.Fatalf("mkdir: %v", err)
		}

		db, err := Open(context.Background(), dbPath)
		if err == nil {
			_ = db.Close()
			t.Fatal("expected Open to reject directory at db path")
		}
	})

	t.Run("db path is FIFO", func(t *testing.T) {
		base := t.TempDir()
		dbPath := filepath.Join(base, "core.db")
		if err := syscall.Mkfifo(dbPath, 0o600); err != nil {
			if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) {
				t.Skipf("Mkfifo not permitted: %v", err)
			}
			t.Fatalf("mkfifo: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		db, err := Open(ctx, dbPath)
		if err == nil {
			_ = db.Close()
			t.Fatal("expected Open to reject FIFO at db path")
		}
	})

	t.Run("storage dir path is regular file", func(t *testing.T) {
		base := t.TempDir()
		notADir := filepath.Join(base, "file")
		if err := os.WriteFile(notADir, []byte("x"), 0o600); err != nil {
			t.Fatalf("write file: %v", err)
		}

		db, err := Open(context.Background(), filepath.Join(notADir, "core.db"))
		if err == nil {
			_ = db.Close()
			t.Fatal("expected Open to reject non-directory parent")
		}
	})
}

func TestOpenRejectsInvalidPaths(t *testing.T) {
	base := t.TempDir()
	invalid := []struct {
		name string
		path string
	}{
		{name: "empty", path: ""},
		{name: "whitespace", path: "   "},
		{name: "memory", path: ":memory:"},
		{name: "memory uppercase", path: ":MEMORY:"},
		{name: "file URI", path: "file:/tmp/core.db"},
		{name: "query injection", path: filepath.Join(base, "core.db?mode=ro")},
		{name: "nul byte", path: filepath.Join(base, "core\x00.db")},
	}

	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(context.Background(), tc.path)
			if err == nil {
				_ = db.Close()
				t.Fatalf("Open(%q) unexpectedly succeeded", tc.path)
			}
		})
	}
}

func assertPerm(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if perm := info.Mode().Perm(); perm != want {
		t.Fatalf("%s perm = %04o, want %04o", path, perm, want)
	}
}
