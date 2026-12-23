package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/archite-os/archite/server/internal/ports"
	_ "modernc.org/sqlite"
)

const (
	DefaultBusyTimeoutMS = 5000
	DefaultMaxReadConns  = 4

	bgYieldStep    = 200 * time.Microsecond
	bgYieldMaxWait = 2 * time.Millisecond
)

var (
	ErrUnsupportedSQLiteVersion = errors.New("sqlite version below minimum 3.51.3")
	ErrDatabaseClosed           = errors.New("sqlite database is closed")

	minSQLiteVersion = [3]int{3, 51, 3}
)

type DB struct {
	path       string
	writer     *sql.DB
	reader     *sql.DB
	writeMu    sync.Mutex
	closeMu    sync.RWMutex
	closed     bool
	hotPending atomic.Int64
}

func Open(ctx context.Context, dbPath string) (*DB, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ensureStorageDir(dbPath); err != nil {
		return nil, err
	}

	writerParams := url.Values{}
	writerParams.Set("_busy_timeout", strconv.Itoa(DefaultBusyTimeoutMS))
	writerParams.Set("_foreign_keys", "on")
	writerParams.Set("_journal_mode", "wal")
	writerParams.Set("_synchronous", "full")
	writerParams.Set("_txlock", "immediate")

	writer, err := sql.Open("sqlite", buildDSN(dbPath, writerParams))
	if err != nil {
		return nil, fmt.Errorf("open sqlite writer %s: %w", dbPath, err)
	}
	writer.SetMaxOpenConns(1)
	writer.SetMaxIdleConns(1)
	writer.SetConnMaxLifetime(0)

	var reader *sql.DB
	cleanup := func() {
		if reader != nil {
			_ = reader.Close()
		}
		_ = writer.Close()
	}

	var version string
	if err := writer.QueryRowContext(ctx, "SELECT sqlite_version()").Scan(&version); err != nil {
		cleanup()
		return nil, fmt.Errorf("query sqlite_version: %w", err)
	}
	if err := checkSQLiteVersion(version); err != nil {
		cleanup()
		return nil, err
	}

	if err := verifyWriterPragmas(ctx, writer); err != nil {
		cleanup()
		return nil, err
	}

	if err := hardenDBFile(dbPath); err != nil {
		cleanup()
		return nil, err
	}

	readerParams := url.Values{}
	readerParams.Set("_busy_timeout", strconv.Itoa(DefaultBusyTimeoutMS))
	readerParams.Set("_foreign_keys", "on")
	readerParams.Set("_synchronous", "full")
	readerParams.Set("_query_only", "1")

	reader, err = sql.Open("sqlite", buildDSN(dbPath, readerParams))
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("open sqlite reader %s: %w", dbPath, err)
	}
	reader.SetMaxOpenConns(DefaultMaxReadConns)
	reader.SetMaxIdleConns(DefaultMaxReadConns)
	reader.SetConnMaxLifetime(0)

	if err := writer.PingContext(ctx); err != nil {
		cleanup()
		return nil, fmt.Errorf("ping sqlite writer: %w", err)
	}
	if err := reader.PingContext(ctx); err != nil {
		cleanup()
		return nil, fmt.Errorf("ping sqlite reader: %w", err)
	}

	return &DB{
		path:   dbPath,
		writer: writer,
		reader: reader,
	}, nil
}

func (d *DB) WithWriteTx(ctx context.Context, fn func(ctx context.Context, tx *sql.Tx) error) error {
	if d == nil {
		return ErrDatabaseClosed
	}
	if fn == nil {
		return errors.New("sqlite write tx callback must not be nil")
	}

	// Increment before writeMu so Tier 1 writers yield while Tier 0 queues.
	d.hotPending.Add(1)
	defer d.hotPending.Add(-1)

	return d.execWriteTx(ctx, fn)
}

func (d *DB) HasHotWrites() bool {
	return d != nil && d.hotPending.Load() > 0
}

// WithBackgroundWriteTx yields briefly while Tier 0 hot writes queue, bounded to prevent starvation.
func (d *DB) WithBackgroundWriteTx(ctx context.Context, fn func(ctx context.Context, tx *sql.Tx) error) error {
	if d == nil {
		return ErrDatabaseClosed
	}
	if fn == nil {
		return errors.New("sqlite write tx callback must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if d.hotPending.Load() > 0 {
		deadline := time.Now().Add(bgYieldMaxWait)
		timer := time.NewTimer(bgYieldStep)
		defer timer.Stop()

		for d.hotPending.Load() > 0 {
			if time.Now().After(deadline) {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
			if d.hotPending.Load() > 0 && time.Now().Before(deadline) {
				timer.Reset(bgYieldStep)
			}
		}
	}

	return d.execWriteTx(ctx, fn)
}

func (d *DB) execWriteTx(ctx context.Context, fn func(ctx context.Context, tx *sql.Tx) error) error {
	d.closeMu.RLock()
	defer d.closeMu.RUnlock()
	if d.closed {
		return ErrDatabaseClosed
	}

	d.writeMu.Lock()
	defer d.writeMu.Unlock()

	tx, err := d.writer.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return fmt.Errorf("begin write tx: %w", err)
	}

	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if err := fn(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit write tx: %w", err)
	}
	committed = true
	return nil
}

func (d *DB) Reader() *sql.DB {
	if d == nil {
		return nil
	}
	return d.reader
}

func (d *DB) PingContext(ctx context.Context) error {
	if d == nil {
		return ErrDatabaseClosed
	}
	d.closeMu.RLock()
	defer d.closeMu.RUnlock()
	if d.closed {
		return ErrDatabaseClosed
	}
	return d.reader.PingContext(ctx)
}

func (d *DB) Close() error {
	if d == nil {
		return nil
	}
	d.closeMu.Lock()
	defer d.closeMu.Unlock()
	if d.closed {
		return nil
	}
	d.closed = true
	return errors.Join(d.reader.Close(), d.writer.Close())
}

func (d *DB) Path() string {
	if d == nil {
		return ""
	}
	return d.path
}

func buildDSN(dbPath string, params url.Values) string {
	u := url.URL{
		Scheme:   "file",
		Path:     filepath.ToSlash(dbPath),
		RawQuery: params.Encode(),
	}
	return u.String()
}

func verifyWriterPragmas(ctx context.Context, writer *sql.DB) error {
	var journalMode string
	if err := writer.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journalMode); err != nil {
		return fmt.Errorf("query pragma journal_mode: %w", err)
	}
	if !strings.EqualFold(journalMode, "wal") {
		return fmt.Errorf("unexpected sqlite journal_mode %q, want wal", journalMode)
	}

	var synchronous int
	if err := writer.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&synchronous); err != nil {
		return fmt.Errorf("query pragma synchronous: %w", err)
	}
	if synchronous != 2 {
		return fmt.Errorf("unexpected sqlite synchronous %d, want 2 (FULL)", synchronous)
	}

	var foreignKeys int
	if err := writer.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&foreignKeys); err != nil {
		return fmt.Errorf("query pragma foreign_keys: %w", err)
	}
	if foreignKeys != 1 {
		return fmt.Errorf("unexpected sqlite foreign_keys %d, want 1", foreignKeys)
	}

	var busyTimeout int
	if err := writer.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busyTimeout); err != nil {
		return fmt.Errorf("query pragma busy_timeout: %w", err)
	}
	if busyTimeout < DefaultBusyTimeoutMS {
		return fmt.Errorf("unexpected sqlite busy_timeout %d, want >= %d", busyTimeout, DefaultBusyTimeoutMS)
	}

	return nil
}

func checkSQLiteVersion(raw string) error {
	ver, err := parseSQLiteVersion(raw)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrUnsupportedSQLiteVersion, err)
	}
	if ver[0] < minSQLiteVersion[0] ||
		(ver[0] == minSQLiteVersion[0] && ver[1] < minSQLiteVersion[1]) ||
		(ver[0] == minSQLiteVersion[0] && ver[1] == minSQLiteVersion[1] && ver[2] < minSQLiteVersion[2]) {
		return fmt.Errorf("%w: got %s", ErrUnsupportedSQLiteVersion, strings.TrimSpace(raw))
	}
	return nil
}

func parseSQLiteVersion(raw string) ([3]int, error) {
	var ver [3]int
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ver, errors.New("empty sqlite version")
	}
	if c := strings.Count(trimmed, "."); c < 2 || c > 3 {
		return ver, fmt.Errorf("invalid sqlite version format %q", raw)
	}
	parts := 0
	for i := 0; ; {
		start := i
		for i < len(trimmed) && trimmed[i] != '.' {
			i++
		}
		part := trimmed[start:i]
		if part == "" {
			return ver, fmt.Errorf("empty version component in %q", raw)
		}
		for j := 0; j < len(part); j++ {
			if part[j] < '0' || part[j] > '9' {
				return ver, fmt.Errorf("non-numeric version component %q in %q", part, raw)
			}
		}
		n, err := strconv.Atoi(part)
		if err != nil {
			return ver, fmt.Errorf("parse version component %q in %q: %w", part, raw, err)
		}
		if parts < 3 {
			ver[parts] = n
		}
		parts++
		if i >= len(trimmed) {
			break
		}
		i++
	}
	return ver, nil
}

func validateDBPath(dbPath string) error {
	trimmed := strings.TrimSpace(dbPath)
	if trimmed == "" {
		return errors.New("sqlite db path must not be empty")
	}
	if strings.EqualFold(trimmed, ":memory:") {
		return errors.New("in-memory sqlite db path is not allowed")
	}
	if strings.HasPrefix(strings.ToLower(trimmed), "file:") {
		return errors.New("sqlite db path must not use file: URI scheme")
	}
	if strings.ContainsRune(dbPath, '?') || strings.ContainsRune(dbPath, '\x00') {
		return errors.New("sqlite db path must not contain query or NUL characters")
	}
	if !filepath.IsAbs(trimmed) {
		return fmt.Errorf("%w: sqlite db path must be absolute: %q", ports.ErrInvalidInput, dbPath)
	}
	return nil
}

func checkDBSiblings(dbPath string) error {
	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		fi, err := os.Lstat(p) //nolint:gosec // G703: p is the configured SQLite dbPath or its -wal/-shm sibling after validateDBPath
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("lstat sqlite file %s: %w", p, err)
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("sqlite file %s must not be a symlink", p)
		}
		if fi.IsDir() {
			return fmt.Errorf("sqlite file %s must not be a directory", p)
		}
	}
	return nil
}
