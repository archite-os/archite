package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func openTestDB(t *testing.T) *DB {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "data", "core.db")
	db, err := Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("Open(%q): %v", dbPath, err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close(): %v", err)
		}
	})
	return db
}

func TestOpenVerifiesSQLiteVersionAndPragmas(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if db.Path() == "" {
		t.Fatal("db.Path() is empty")
	}

	var version string
	if err := db.Reader().QueryRowContext(ctx, "SELECT sqlite_version()").Scan(&version); err != nil {
		t.Fatalf("query sqlite_version: %v", err)
	}
	t.Logf("live sqlite_version=%s", version)
	if err := checkSQLiteVersion(version); err != nil {
		t.Fatalf("live sqlite_version %q failed gate: %v", version, err)
	}

	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		var journalMode string
		if err := tx.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journalMode); err != nil {
			return err
		}
		if journalMode != "wal" {
			return fmt.Errorf("writer journal_mode = %q, want wal", journalMode)
		}

		var synchronous int
		if err := tx.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&synchronous); err != nil {
			return err
		}
		if synchronous != 2 {
			return fmt.Errorf("writer synchronous = %d, want 2", synchronous)
		}

		var foreignKeys int
		if err := tx.QueryRowContext(ctx, "PRAGMA foreign_keys").Scan(&foreignKeys); err != nil {
			return err
		}
		if foreignKeys != 1 {
			return fmt.Errorf("writer foreign_keys = %d, want 1", foreignKeys)
		}

		var busyTimeout int
		if err := tx.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busyTimeout); err != nil {
			return err
		}
		if busyTimeout < DefaultBusyTimeoutMS {
			return fmt.Errorf("writer busy_timeout = %d, want >= %d", busyTimeout, DefaultBusyTimeoutMS)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify writer pragmas: %v", err)
	}

	var queryOnly int
	if err := db.Reader().QueryRowContext(ctx, "PRAGMA query_only").Scan(&queryOnly); err != nil {
		t.Fatalf("reader pragma query_only: %v", err)
	}
	if queryOnly != 1 {
		t.Fatalf("reader query_only = %d, want 1", queryOnly)
	}
}

func TestReaderRejectsWrites(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY)")
		return err
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}

	if _, err := db.Reader().ExecContext(ctx, "INSERT INTO items (id) VALUES (1)"); err == nil {
		t.Fatal("reader ExecContext unexpectedly succeeded on read-only pool")
	}
}

func TestCheckSQLiteVersion(t *testing.T) {
	accepted := []string{
		"3.51.3",
		"3.51.4",
		"3.52.0",
		"3.53.3",
		"4.0.0",
		"3.51.3.1",
		" 3.51.3 ",
	}
	for _, v := range accepted {
		t.Run("accept/"+v, func(t *testing.T) {
			if err := checkSQLiteVersion(v); err != nil {
				t.Fatalf("checkSQLiteVersion(%q) = %v, want nil", v, err)
			}
		})
	}

	rejected := []string{
		"3.51.2",
		"3.50.9",
		"3.45.0",
		"2.99.99",
		"",
		"   ",
		"3.51",
		"3.51.3.1.0",
		"3.51.3-beta",
		"+3.51.3",
		"3..3",
		"a.b.c",
		"3.51.2.99",
		"999999999999999999999.51.3",
	}
	for _, v := range rejected {
		t.Run("reject/"+v, func(t *testing.T) {
			err := checkSQLiteVersion(v)
			if !errors.Is(err, ErrUnsupportedSQLiteVersion) {
				t.Fatalf("checkSQLiteVersion(%q) = %v, want ErrUnsupportedSQLiteVersion", v, err)
			}
		})
	}
}

func TestPingContextDoesNotBlockBehindWriteTx(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	entered := make(chan struct{})
	release := make(chan struct{})
	txDone := make(chan error, 1)

	go func() {
		txDone <- db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
			close(entered)
			<-release
			return nil
		})
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("WithWriteTx did not enter callback within 2s")
	}

	pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		close(release)
		select {
		case txErr := <-txDone:
			if txErr != nil {
				t.Logf("WithWriteTx error: %v", txErr)
			}
		case <-time.After(2 * time.Second):
			t.Logf("WithWriteTx did not return after release")
		}
		t.Fatalf("PingContext while WithWriteTx held: %v", err)
	}

	close(release)
	select {
	case err := <-txDone:
		if err != nil {
			t.Fatalf("WithWriteTx: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WithWriteTx did not return within 2s after release")
	}
}

func TestCloseLifecycleAndReaderNonNil(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "core.db")
	db, err := Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	if db.Reader() == nil {
		t.Fatal("Reader() returned nil after Close()")
	}
	var one int
	if err := db.Reader().QueryRowContext(context.Background(), "SELECT 1").Scan(&one); err == nil || !strings.Contains(err.Error(), "database is closed") {
		t.Fatalf("Reader query after Close() = %v, want database is closed error", err)
	}

	if err := db.PingContext(context.Background()); !errors.Is(err, ErrDatabaseClosed) {
		t.Fatalf("PingContext after Close() = %v, want ErrDatabaseClosed", err)
	}

	err = db.WithWriteTx(context.Background(), func(_ context.Context, _ *sql.Tx) error {
		return nil
	})
	if !errors.Is(err, ErrDatabaseClosed) {
		t.Fatalf("WithWriteTx after Close() = %v, want ErrDatabaseClosed", err)
	}
}

func TestWithWriteTxRejectsNilCallback(t *testing.T) {
	db := openTestDB(t)
	if err := db.WithWriteTx(context.Background(), nil); err == nil {
		t.Fatal("WithWriteTx(nil) unexpectedly succeeded")
	}
}

func TestWithWriteTxRollbackOnErrorAndPanic(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "CREATE TABLE counters (id INTEGER PRIMARY KEY, val INTEGER NOT NULL)")
		return err
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}

	sentinel := errors.New("abort tx")
	err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "INSERT INTO counters (id, val) VALUES (1, 10)"); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("WithWriteTx error = %v, want %v", err, sentinel)
	}

	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("expected panic to propagate from WithWriteTx")
			}
		}()
		_ = db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, "INSERT INTO counters (id, val) VALUES (2, 20)"); err != nil {
				return err
			}
			panic("boom")
		})
	}()

	var count int
	if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM counters").Scan(&count); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if count != 0 {
		t.Fatalf("row count after error+panic rollbacks = %d, want 0", count)
	}

	// writeMu must have been released after the panic; a subsequent write
	// tx should complete without blocking.
	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO counters (id, val) VALUES (3, 30)")
		return err
	}); err != nil {
		t.Fatalf("WithWriteTx after panic: %v", err)
	}
	if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM counters").Scan(&count); err != nil {
		t.Fatalf("count rows after follow-up tx: %v", err)
	}
	if count != 1 {
		t.Fatalf("row count after follow-up tx = %d, want 1", count)
	}
}

func TestWithWriteTxRollbackOnForeignKeyViolation(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "CREATE TABLE parents (id INTEGER PRIMARY KEY)"); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "CREATE TABLE children (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES parents(id))")
		return err
	}); err != nil {
		t.Fatalf("create tables: %v", err)
	}

	err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO children (id, parent_id) VALUES (1, 999)")
		return err
	})
	if err == nil {
		t.Fatal("expected foreign key violation to fail the tx")
	}

	var count int
	if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM children").Scan(&count); err != nil {
		t.Fatalf("count children: %v", err)
	}
	if count != 0 {
		t.Fatalf("children count after FK violation = %d, want 0", count)
	}
}

func TestOpenCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	base := t.TempDir()
	dbPath := filepath.Join(base, "data", "core.db")
	db, err := Open(ctx, dbPath)
	if !errors.Is(err, context.Canceled) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("Open with canceled ctx = %v, want context.Canceled", err)
	}
	if _, err := os.Stat(filepath.Dir(dbPath)); !os.IsNotExist(err) {
		t.Fatalf("expected no storage dir created on canceled ctx, stat err = %v", err)
	}
}

func TestConcurrentWritersAndReadersNoBusy(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, worker INTEGER NOT NULL, seq INTEGER NOT NULL)")
		return err
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}

	const (
		numWriters   = 16
		writesPerGor = 15
		numReaders   = 8
	)

	var writerWG sync.WaitGroup
	var readerWG sync.WaitGroup
	errCh := make(chan error, numWriters+numReaders)
	var writesDone atomic.Bool
	var readIters atomic.Int64

	for w := 0; w < numWriters; w++ {
		writerWG.Add(1)
		go func(workerID int) {
			defer writerWG.Done()
			for i := 0; i < writesPerGor; i++ {
				if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
					_, err := tx.ExecContext(ctx, "INSERT INTO events (worker, seq) VALUES (?, ?)", workerID, i)
					return err
				}); err != nil {
					errCh <- fmt.Errorf("writer %d iter %d: %w", workerID, i, err)
					return
				}
			}
		}(w)
	}

	for r := 0; r < numReaders; r++ {
		readerWG.Add(1)
		go func(readerID int) {
			defer readerWG.Done()
			for !writesDone.Load() {
				var count int
				if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&count); err != nil {
					errCh <- fmt.Errorf("reader %d: %w", readerID, err)
					return
				}
				readIters.Add(1)
			}
		}(r)
	}

	writerWG.Wait()
	writesDone.Store(true)
	readerWG.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent error: %v", err)
	}

	if readIters.Load() == 0 {
		t.Fatal("no concurrent reads occurred")
	}

	var total int
	if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM events").Scan(&total); err != nil {
		t.Fatalf("final count: %v", err)
	}
	want := numWriters * writesPerGor
	if total != want {
		t.Fatalf("total rows = %d, want %d", total, want)
	}

	var distinct int
	if err := db.Reader().QueryRowContext(ctx,
		"SELECT COUNT(*) FROM (SELECT DISTINCT worker, seq FROM events)").Scan(&distinct); err != nil {
		t.Fatalf("distinct count: %v", err)
	}
	if distinct != want {
		t.Fatalf("distinct (worker, seq) = %d, want %d (duplicate or lost writes)", distinct, want)
	}
}

func TestHasHotWritesAndBackgroundWriteTx(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()

	var nilDB *DB
	if nilDB.HasHotWrites() {
		t.Fatal("nil DB HasHotWrites() = true, want false")
	}
	if db.HasHotWrites() {
		t.Fatal("idle DB HasHotWrites() = true, want false")
	}

	closedDB := openTestDB(t)
	if err := closedDB.Close(); err != nil {
		t.Fatalf("close DB: %v", err)
	}
	if closedDB.HasHotWrites() {
		t.Fatal("closed DB HasHotWrites() = true, want false")
	}
	if err := closedDB.WithBackgroundWriteTx(ctx, func(_ context.Context, _ *sql.Tx) error {
		return nil
	}); !errors.Is(err, ErrDatabaseClosed) {
		t.Fatalf("closed DB WithBackgroundWriteTx err = %v, want ErrDatabaseClosed", err)
	}

	if err := func() (err error) {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("nilDB.WithBackgroundWriteTx panicked: %v", r)
			}
		}()
		return nilDB.WithBackgroundWriteTx(ctx, func(_ context.Context, _ *sql.Tx) error {
			return nil
		})
	}(); err == nil {
		t.Fatal("nilDB.WithBackgroundWriteTx unexpectedly succeeded")
	}

	if err := db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "CREATE TABLE bg_items (id INTEGER PRIMARY KEY)")
		return err
	}); err != nil {
		t.Fatalf("create table: %v", err)
	}

	// Nil callback on valid DB must fail closed.
	if err := db.WithBackgroundWriteTx(ctx, nil); err == nil {
		t.Fatal("WithBackgroundWriteTx(nil) unexpectedly succeeded")
	}

	// While Tier 0 holds writeMu, HasHotWrites() is true and Tier 1 yields
	// boundedly (~2ms) before waiting on writeMu rather than starving.
	entered := make(chan struct{})
	release := make(chan struct{})
	hotDone := make(chan error, 1)
	go func() {
		hotDone <- db.WithWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
			close(entered)
			<-release
			_, err := tx.ExecContext(ctx, "INSERT INTO bg_items (id) VALUES (1)")
			return err
		})
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("Tier 0 WithWriteTx did not enter")
	}

	if !db.HasHotWrites() {
		close(release)
		select {
		case err := <-hotDone:
			if err != nil {
				t.Errorf("Tier 0 WithWriteTx: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Errorf("Tier 0 WithWriteTx did not finish after release")
		}
		t.Fatal("HasHotWrites() = false while Tier 0 WithWriteTx active")
	}

	// Canceled ctx must abort WithBackgroundWriteTx before the callback runs.
	var bgCancelCallbackRan atomic.Bool
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	err := db.WithBackgroundWriteTx(cancelCtx, func(_ context.Context, _ *sql.Tx) error {
		bgCancelCallbackRan.Store(true)
		return nil
	})
	if bgCancelCallbackRan.Load() {
		close(release)
		select {
		case hotErr := <-hotDone:
			if hotErr != nil {
				t.Errorf("Tier 0 WithWriteTx: %v", hotErr)
			}
		case <-time.After(2 * time.Second):
			t.Errorf("Tier 0 WithWriteTx did not finish after release")
		}
		t.Fatal("callback executed despite canceled context")
	}
	if !errors.Is(err, context.Canceled) {
		close(release)
		select {
		case hotErr := <-hotDone:
			if hotErr != nil {
				t.Errorf("Tier 0 WithWriteTx: %v", hotErr)
			}
		case <-time.After(2 * time.Second):
			t.Errorf("Tier 0 WithWriteTx did not finish after release")
		}
		t.Fatalf("WithBackgroundWriteTx canceled err = %v, want context.Canceled", err)
	}

	bgStarted := make(chan struct{})
	bgDone := make(chan error, 1)
	go func() {
		close(bgStarted)
		bgDone <- db.WithBackgroundWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, "INSERT INTO bg_items (id) VALUES (2)")
			return err
		})
	}()

	<-bgStarted
	time.Sleep(20 * time.Millisecond)
	close(release)

	select {
	case err := <-hotDone:
		if err != nil {
			t.Fatalf("Tier 0 WithWriteTx: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Tier 0 WithWriteTx did not finish within 2s after release")
	}

	select {
	case err := <-bgDone:
		if err != nil {
			t.Fatalf("Tier 1 WithBackgroundWriteTx: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Tier 1 WithBackgroundWriteTx did not finish within 2s after Tier 0 release")
	}

	if db.HasHotWrites() {
		t.Fatal("HasHotWrites() = true after Tier 0 completed")
	}

	// Rollback on error in WithBackgroundWriteTx.
	sentinel := errors.New("abort bg tx")
	if err := db.WithBackgroundWriteTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "INSERT INTO bg_items (id) VALUES (3)"); err != nil {
			return err
		}
		return sentinel
	}); !errors.Is(err, sentinel) {
		t.Fatalf("WithBackgroundWriteTx error = %v, want %v", err, sentinel)
	}

	var count int
	if err := db.Reader().QueryRowContext(ctx, "SELECT COUNT(*) FROM bg_items").Scan(&count); err != nil {
		t.Fatalf("count bg_items: %v", err)
	}
	if count != 2 {
		t.Fatalf("bg_items count = %d, want 2", count)
	}

	// Verify both rows persisted in serialized order (Tier 0 id=1 before Tier 1 id=2).
	rows, err := db.Reader().QueryContext(ctx, "SELECT id FROM bg_items ORDER BY id")
	if err != nil {
		t.Fatalf("query ids: %v", err)
	}
	var ids []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			t.Fatalf("scan id: %v", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		t.Fatalf("rows iteration: %v", err)
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("rows.Close(): %v", err)
	}
	if len(ids) != 2 || ids[0] != 1 || ids[1] != 2 {
		t.Fatalf("bg_items ids = %v, want [1, 2]", ids)
	}
}
