//go:build unix

package grpcserver

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestEnsureSocketDirHardensPermissions(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "archite")
	if err := os.Mkdir(dir, 0o755); err != nil { //nolint:gosec // G301: intentional loose perm for hardening test
		t.Fatalf("mkdir: %v", err)
	}

	if err := ensureSocketDir(filepath.Join(dir, "dev.sock")); err != nil {
		t.Fatalf("ensureSocketDir: %v", err)
	}

	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if perm := fi.Mode().Perm(); perm != 0o700 {
		t.Fatalf("got perm %o, want 0700", perm)
	}
}

func TestEnsureSocketDirRejectsSymlink(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	target := filepath.Join(tmp, "real")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatalf("mkdir target: %v", err)
	}
	link := filepath.Join(tmp, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	if err := ensureSocketDir(filepath.Join(link, "dev.sock")); err == nil {
		t.Fatalf("expected symlink socket dir to be rejected")
	}
}

func TestEnsureSocketDirRejectsBrokenSymlink(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	link := filepath.Join(tmp, "broken-link")
	if err := os.Symlink(filepath.Join(tmp, "does-not-exist"), link); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	if err := ensureSocketDir(filepath.Join(link, "dev.sock")); err == nil {
		t.Fatalf("expected broken symlink socket dir to be rejected")
	}
}

func TestEnsureSocketDirRejectsRegularFile(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	f := filepath.Join(tmp, "notadir")
	if err := os.WriteFile(f, []byte("x"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}

	if err := ensureSocketDir(filepath.Join(f, "dev.sock")); err == nil {
		t.Fatalf("expected regular file as socket dir to be rejected")
	}
}

func TestSocketLockPreventsSecondInstance(t *testing.T) {
	t.Parallel()
	sockPath := filepath.Join(t.TempDir(), "archite-test.sock")

	f1, err := acquireSocketLock(sockPath)
	if err != nil {
		t.Fatalf("first lock: %v", err)
	}

	lockFI, err := os.Stat(sockPath + ".lock")
	if err != nil {
		_ = f1.Close()
		t.Fatalf("stat lock: %v", err)
	}
	if perm := lockFI.Mode().Perm(); perm != 0o600 {
		_ = f1.Close()
		t.Fatalf("lock perm = %o, want 0600", perm)
	}

	if _, err := acquireSocketLock(sockPath); err == nil {
		_ = f1.Close()
		t.Fatalf("second lock should have failed while first is held")
	}
	if err := f1.Close(); err != nil {
		t.Fatalf("close first lock: %v", err)
	}

	f2, err := acquireSocketLock(sockPath)
	if err != nil {
		t.Fatalf("lock after release: %v", err)
	}
	t.Cleanup(func() { _ = f2.Close() })
}

func TestOpenHardensDirAndSocketPermissionsAndMode(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "archite")
	if err := os.Mkdir(dir, 0o755); err != nil { //nolint:gosec // G301: intentional loose perm for hardening test
		t.Fatalf("mkdir: %v", err)
	}
	sockPath := filepath.Join(dir, "dev.sock")

	lis, err := Open(t.Context(), sockPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() {
		if err := lis.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	dirFI, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if perm := dirFI.Mode().Perm(); perm != 0o700 {
		t.Fatalf("dir perm = %o, want 0700", perm)
	}

	sockFI, err := os.Lstat(sockPath)
	if err != nil {
		t.Fatalf("lstat sock: %v", err)
	}
	if sockFI.Mode()&os.ModeSocket == 0 {
		t.Fatalf("expected %s to be a Unix socket, mode = %v", sockPath, sockFI.Mode())
	}
	if perm := sockFI.Mode().Perm(); perm != 0o600 {
		t.Fatalf("sock perm = %o, want 0600", perm)
	}
}

func TestOpenRecoversStaleSocket(t *testing.T) {
	t.Parallel()
	sockPath := filepath.Join(t.TempDir(), "stale.sock")

	// Simula un socket huérfano dejado por un crash previo (sin flock activo).
	raw, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen stale: %v", err)
	}
	unixLn, ok := raw.(*net.UnixListener)
	if !ok {
		_ = raw.Close()
		t.Fatalf("expected *net.UnixListener")
	}
	unixLn.SetUnlinkOnClose(false)
	if err := unixLn.Close(); err != nil {
		t.Fatalf("close stale: %v", err)
	}

	lis, err := Open(t.Context(), sockPath)
	if err != nil {
		t.Fatalf("open over stale socket: %v", err)
	}
	t.Cleanup(func() {
		if err := lis.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})
}

func TestOpenRejectsSymlinkLock(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	target := filepath.Join(tmp, "target")
	if err := os.WriteFile(target, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write target: %v", err)
	}
	sockPath := filepath.Join(tmp, "dev.sock")
	if err := os.Symlink(target, sockPath+".lock"); err != nil {
		t.Fatalf("symlink lock: %v", err)
	}

	if lis, err := Open(t.Context(), sockPath); err == nil {
		_ = lis.Close()
		t.Fatalf("expected symlink lock file to be rejected")
	}
}

func TestOpenRejectsDirectoryAtLockPath(t *testing.T) {
	t.Parallel()
	sockPath := filepath.Join(t.TempDir(), "dev.sock")
	if err := os.Mkdir(sockPath+".lock", 0o700); err != nil {
		t.Fatalf("mkdir lock: %v", err)
	}

	if lis, err := Open(t.Context(), sockPath); err == nil {
		_ = lis.Close()
		t.Fatalf("expected directory at lock path to be rejected")
	}
}

func TestOpenRejectsSymlinkSocket(t *testing.T) {
	t.Parallel()
	tmp := t.TempDir()
	target := filepath.Join(tmp, "target")
	if err := os.WriteFile(target, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write target: %v", err)
	}
	sockPath := filepath.Join(tmp, "dev.sock")
	if err := os.Symlink(target, sockPath); err != nil {
		t.Fatalf("symlink sock: %v", err)
	}

	if lis, err := Open(t.Context(), sockPath); err == nil {
		_ = lis.Close()
		t.Fatalf("expected symlink socket path to be rejected")
	}
	data, err := os.ReadFile(target) //nolint:gosec // G304: test temp file
	if err != nil || string(data) != "keep" {
		t.Fatalf("symlink target was modified or removed: data=%q err=%v", data, err)
	}

	// El flock adquirido antes del fallo debe quedar liberado.
	lockFile, err := acquireSocketLock(sockPath)
	if err != nil {
		t.Fatalf("lock remained held after failed Open: %v", err)
	}
	t.Cleanup(func() { _ = lockFile.Close() })
}

func TestOpenRejectsRegularFileAtSocketPath(t *testing.T) {
	t.Parallel()
	sockPath := filepath.Join(t.TempDir(), "dev.sock")
	if err := os.WriteFile(sockPath, []byte("important-data"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}

	if lis, err := Open(t.Context(), sockPath); err == nil {
		_ = lis.Close()
		t.Fatalf("expected regular file at socket path to be rejected")
	}

	data, err := os.ReadFile(sockPath) //nolint:gosec // G304: test temp file
	if err != nil || string(data) != "important-data" {
		t.Fatalf("regular file was modified or removed: data=%q err=%v", data, err)
	}

	lockFile, err := acquireSocketLock(sockPath)
	if err != nil {
		t.Fatalf("lock remained held after failed Open: %v", err)
	}
	t.Cleanup(func() { _ = lockFile.Close() })
}

func TestOpenConcurrentOnlyOneWins(t *testing.T) {
	t.Parallel()
	sockPath := filepath.Join(t.TempDir(), "concurrent.sock")

	type openResult struct {
		lis *Listener
		err error
	}

	start := make(chan struct{})
	results := make(chan openResult, 2)
	var wg sync.WaitGroup
	wg.Add(2)

	for range 2 {
		go func() {
			defer wg.Done()
			<-start
			lis, err := Open(t.Context(), sockPath)
			results <- openResult{lis: lis, err: err}
		}()
	}

	close(start)
	wg.Wait()
	close(results)

	var wins, errs int
	for res := range results {
		if res.lis != nil {
			lis := res.lis
			t.Cleanup(func() {
				if err := lis.Close(); err != nil {
					t.Errorf("close winning listener: %v", err)
				}
			})
		}
		if res.err == nil {
			wins++
		} else {
			errs++
		}
	}

	if wins != 1 || errs != 1 {
		t.Fatalf("concurrent Open results: wins=%d errs=%d, want 1 win and 1 error", wins, errs)
	}
}

func TestListenerCloseIdempotentAndAllowsReopen(t *testing.T) {
	t.Parallel()
	sockPath := filepath.Join(t.TempDir(), "dev.sock")

	lis1, err := Open(t.Context(), sockPath)
	if err != nil {
		t.Fatalf("open 1: %v", err)
	}
	if err := lis1.Close(); err != nil {
		t.Fatalf("close 1: %v", err)
	}
	if err := lis1.Close(); err != nil {
		t.Fatalf("close 2 (idempotent): %v", err)
	}
	if _, err := os.Lstat(sockPath); !os.IsNotExist(err) {
		t.Fatalf("expected socket to be removed after close, stat err = %v", err)
	}

	lis2, err := Open(t.Context(), sockPath)
	if err != nil {
		t.Fatalf("open 2 after close: %v", err)
	}
	t.Cleanup(func() {
		if err := lis2.Close(); err != nil {
			t.Errorf("close 2: %v", err)
		}
	})
}

func TestOpenRejectsOverlongSocketPath(t *testing.T) {
	t.Parallel()
	longDir := filepath.Join(t.TempDir(), strings.Repeat("a", 120))
	sockPath := filepath.Join(longDir, "dev.sock")

	if lis, err := Open(t.Context(), sockPath); err == nil {
		_ = lis.Close()
		t.Fatalf("expected overlong sun_path to fail cleanly")
	}
}
