package gitws

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func runTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = cleanGitEnv()
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("git %v in %s failed: %v\nstderr: %s", args, dir, err, stderr.String())
	}
	return strings.TrimSpace(stdout.String())
}

func initTestRepo(t *testing.T) (repoDir string, headSHA string) {
	t.Helper()
	repoDir = t.TempDir()
	runTestGit(t, repoDir, "init")
	runTestGit(t, repoDir, "config", "user.name", "Test User")
	runTestGit(t, repoDir, "config", "user.email", "test@example.com")

	initFile := filepath.Join(repoDir, "tracked.txt")
	if err := os.WriteFile(initFile, []byte("line1\nline2\n"), 0o600); err != nil {
		t.Fatalf("write initial file: %v", err)
	}
	runTestGit(t, repoDir, "add", "tracked.txt")
	runTestGit(t, repoDir, "commit", "-m", "initial commit")
	headSHA = runTestGit(t, repoDir, "rev-parse", "HEAD")
	return repoDir, headSHA
}

func fileSHA256(t *testing.T, path string) [32]byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return sha256.Sum256(data)
}

func TestNewManagerValidation(t *testing.T) {
	wsRoot := t.TempDir()

	if _, err := NewManager("", DefaultTimeout); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for empty workspacesRoot, got %v", err)
	}
	if _, err := NewManager("   ", DefaultTimeout); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for whitespace workspacesRoot, got %v", err)
	}
	if _, err := NewManager(wsRoot, 0); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for zero timeout, got %v", err)
	}
	if _, err := NewManager(wsRoot, -time.Second); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for negative timeout, got %v", err)
	}

	cfg := DefaultConfig(wsRoot)
	if cfg.Timeout != 30*time.Second {
		t.Fatalf("expected DefaultConfig timeout 30s, got %v", cfg.Timeout)
	}
	mgr, err := New(cfg)
	if err != nil {
		t.Fatalf("New(DefaultConfig) failed: %v", err)
	}
	if mgr.timeout != 30*time.Second {
		t.Fatalf("expected manager timeout 30s, got %v", mgr.timeout)
	}
}

func TestCreateWorktreeDetachedAndDevCheckoutUntouched(t *testing.T) {
	repoDir, headSHA := initTestRepo(t)
	wsRoot := t.TempDir()

	// Leave dirty tracked edit, staged change, and untracked file in developer checkout.
	devDirtyPath := filepath.Join(repoDir, "tracked.txt")
	if err := os.WriteFile(devDirtyPath, []byte("dev dirty edit\n"), 0o600); err != nil {
		t.Fatalf("write dev dirty edit: %v", err)
	}
	devUntrackedPath := filepath.Join(repoDir, "dev-notes.txt")
	if err := os.WriteFile(devUntrackedPath, []byte("keep me untouched\n"), 0o600); err != nil {
		t.Fatalf("write dev untracked: %v", err)
	}

	devBranchBefore := runTestGit(t, repoDir, "symbolic-ref", "--short", "HEAD")
	devHeadBefore := runTestGit(t, repoDir, "rev-parse", "HEAD")
	devIndexHashBefore := fileSHA256(t, filepath.Join(repoDir, ".git", "index"))
	devDirtyHashBefore := fileSHA256(t, devDirtyPath)
	devUntrackedHashBefore := fileSHA256(t, devUntrackedPath)

	mgr, err := NewManager(wsRoot, DefaultTimeout)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	runID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}

	info, err := mgr.CreateWorktree(context.Background(), repoDir, runID, "")
	if err != nil {
		t.Fatalf("CreateWorktree: %v", err)
	}
	if info.BaseSHA != headSHA {
		t.Fatalf("expected BaseSHA %s, got %s", headSHA, info.BaseSHA)
	}

	// Verify worktree is outside repoDir at <ws_root>/<repo-id>/<run-id>.
	relToRepo, err := filepath.Rel(repoDir, info.Path)
	if err != nil || !strings.HasPrefix(relToRepo, "..") {
		t.Fatalf("worktree %q must be outside repoDir %q (rel=%q, err=%v)", info.Path, repoDir, relToRepo, err)
	}
	realWSRoot, err := filepath.EvalSymlinks(wsRoot)
	if err != nil {
		t.Fatalf("EvalSymlinks(wsRoot): %v", err)
	}
	relToWS, err := filepath.Rel(realWSRoot, info.Path)
	if err != nil {
		t.Fatalf("Rel(wsRoot, worktree): %v", err)
	}
	parts := strings.Split(relToWS, string(filepath.Separator))
	if len(parts) != 2 || len(parts[0]) != 16 || parts[1] != runID.String() {
		t.Fatalf("expected <repo-id(16)>/<run-id>, got %q", relToWS)
	}

	// Verify worktree is detached at baseSHA and has clean committed content (not dev dirty edit).
	wtHead := runTestGit(t, info.Path, "rev-parse", "HEAD")
	if wtHead != headSHA {
		t.Fatalf("worktree HEAD = %s, want %s", wtHead, headSHA)
	}
	symCmd := exec.Command("git", "symbolic-ref", "-q", "HEAD")
	symCmd.Dir = info.Path
	symCmd.Env = cleanGitEnv()
	if symErr := symCmd.Run(); symErr == nil {
		t.Fatalf("expected detached HEAD in worktree, but symbolic-ref succeeded")
	}
	wtContent, err := os.ReadFile(filepath.Join(info.Path, "tracked.txt"))
	if err != nil {
		t.Fatalf("read worktree tracked.txt: %v", err)
	}
	if string(wtContent) != "line1\nline2\n" {
		t.Fatalf("worktree tracked.txt = %q, want committed content", string(wtContent))
	}

	// Verify developer checkout branch, HEAD, index, and working files are byte-for-byte untouched.
	if got := runTestGit(t, repoDir, "symbolic-ref", "--short", "HEAD"); got != devBranchBefore {
		t.Fatalf("dev branch changed: %q -> %q", devBranchBefore, got)
	}
	if got := runTestGit(t, repoDir, "rev-parse", "HEAD"); got != devHeadBefore {
		t.Fatalf("dev HEAD changed: %q -> %q", devHeadBefore, got)
	}
	if got := fileSHA256(t, filepath.Join(repoDir, ".git", "index")); got != devIndexHashBefore {
		t.Fatalf("dev .git/index modified")
	}
	if got := fileSHA256(t, devDirtyPath); got != devDirtyHashBefore {
		t.Fatalf("dev dirty file modified")
	}
	if got := fileSHA256(t, devUntrackedPath); got != devUntrackedHashBefore {
		t.Fatalf("dev untracked file modified")
	}
}

func TestCreateWorktreeCanonicalRepoIDSameAcrossSymlinkAndLinkedWorktree(t *testing.T) {
	repoDir, baseSHA := initTestRepo(t)
	wsRoot := t.TempDir()

	// Create second commit on a separate branch to test explicit baseRef resolution too.
	runTestGit(t, repoDir, "checkout", "-b", "feature")
	if err := os.WriteFile(filepath.Join(repoDir, "feature.txt"), []byte("feature\n"), 0o600); err != nil {
		t.Fatalf("write feature.txt: %v", err)
	}
	runTestGit(t, repoDir, "add", "feature.txt")
	runTestGit(t, repoDir, "commit", "-m", "feature commit")
	featureSHA := runTestGit(t, repoDir, "rev-parse", "HEAD")

	// Symlink pointing to repoDir.
	symlinkParent := t.TempDir()
	repoSymlink := filepath.Join(symlinkParent, "repo-link")
	if err := os.Symlink(repoDir, repoSymlink); err != nil {
		t.Fatalf("symlink repo: %v", err)
	}

	mgr, err := NewManager(wsRoot, DefaultTimeout)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	runFirst, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	infoFirst, err := mgr.CreateWorktree(context.Background(), repoDir, runFirst, baseSHA)
	if err != nil {
		t.Fatalf("CreateWorktree primary: %v", err)
	}

	runSecond, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	infoSecond, err := mgr.CreateWorktree(context.Background(), repoSymlink, runSecond, "feature")
	if err != nil {
		t.Fatalf("CreateWorktree symlink: %v", err)
	}
	if infoSecond.BaseSHA != featureSHA {
		t.Fatalf("expected BaseSHA %s for feature, got %s", featureSHA, infoSecond.BaseSHA)
	}

	runThird, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	infoThird, err := mgr.CreateWorktree(context.Background(), infoFirst.Path, runThird, "HEAD")
	if err != nil {
		t.Fatalf("CreateWorktree from linked worktree: %v", err)
	}

	repoIDFirst := filepath.Base(filepath.Dir(infoFirst.Path))
	repoIDSecond := filepath.Base(filepath.Dir(infoSecond.Path))
	repoIDThird := filepath.Base(filepath.Dir(infoThird.Path))
	if repoIDFirst != repoIDSecond || repoIDFirst != repoIDThird {
		t.Fatalf("repo-id mismatch across canonical paths: %q vs %q vs %q", repoIDFirst, repoIDSecond, repoIDThird)
	}
}

func TestDiffAndDiffStatAgainstBaseSHAWithUntrackedSubdirsAndNoIndexMutation(t *testing.T) {
	repoDir, baseSHA := initTestRepo(t)
	wsRoot := t.TempDir()

	mgr, err := NewManager(wsRoot, DefaultTimeout)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	runID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	info, err := mgr.CreateWorktree(context.Background(), repoDir, runID, "HEAD")
	if err != nil {
		t.Fatalf("CreateWorktree: %v", err)
	}

	// Modify tracked file in worktree.
	if err := os.WriteFile(filepath.Join(info.Path, "tracked.txt"), []byte("line1\nline2-edited\nline3\n"), 0o600); err != nil {
		t.Fatalf("modify tracked.txt: %v", err)
	}

	// Create untracked files inside newly created untracked subdirectories,
	// including no-trailing-newline, empty, space-in-name, binary, and symlink.
	nestedDir := filepath.Join(info.Path, "untracked_pkg", "sub")
	if err := os.MkdirAll(nestedDir, 0o750); err != nil {
		t.Fatalf("mkdir nested untracked: %v", err)
	}
	if err := os.WriteFile(filepath.Join(nestedDir, "hello.go"), []byte("package sub\n\nfunc Hello() {}\n"), 0o600); err != nil {
		t.Fatalf("write nested untracked: %v", err)
	}
	spaceDir := filepath.Join(info.Path, "dir with space")
	if err := os.MkdirAll(spaceDir, 0o750); err != nil {
		t.Fatalf("mkdir space dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(spaceDir, "no newline.txt"), []byte("alpha\nbeta"), 0o600); err != nil {
		t.Fatalf("write no-newline file: %v", err)
	}
	if err := os.WriteFile(filepath.Join(nestedDir, "empty.txt"), nil, 0o600); err != nil {
		t.Fatalf("write empty file: %v", err)
	}
	if err := os.WriteFile(filepath.Join(nestedDir, "blob.bin"), []byte{0x00, 0x01, 0x02, 0xff}, 0o600); err != nil {
		t.Fatalf("write binary file: %v", err)
	}
	if err := os.Symlink("/nonexistent/target", filepath.Join(nestedDir, "dangling.lnk")); err != nil {
		t.Fatalf("create symlink: %v", err)
	}

	// Developer commits a completely different change on main branch AFTER worktree creation.
	if err := os.WriteFile(filepath.Join(repoDir, "later.txt"), []byte("dev later commit\n"), 0o600); err != nil {
		t.Fatalf("write later.txt: %v", err)
	}
	runTestGit(t, repoDir, "add", "later.txt")
	runTestGit(t, repoDir, "commit", "-m", "developer advances main")

	// Capture worktree index hash before Diff/DiffStat to prove zero git add -N / index mutation.
	wtGitDir := runTestGit(t, info.Path, "rev-parse", "--git-dir")
	if !filepath.IsAbs(wtGitDir) {
		wtGitDir = filepath.Join(info.Path, wtGitDir)
	}
	wtIndexPath := filepath.Join(wtGitDir, "index")
	wtIndexBefore := fileSHA256(t, wtIndexPath)

	diffOut, err := mgr.Diff(context.Background(), info.Path, info.BaseSHA)
	if err != nil {
		t.Fatalf("Diff: %v", err)
	}
	statOut, err := mgr.DiffStat(context.Background(), info.Path, info.BaseSHA)
	if err != nil {
		t.Fatalf("DiffStat: %v", err)
	}

	// Index must remain byte-for-byte identical and staged files must be empty.
	wtIndexAfter := fileSHA256(t, wtIndexPath)
	if wtIndexAfter != wtIndexBefore {
		t.Fatalf("worktree git index was mutated during Diff/DiffStat")
	}
	if cached := runTestGit(t, info.Path, "diff", "--cached", "--name-only"); cached != "" {
		t.Fatalf("expected empty staged index, got %q", cached)
	}

	// Verify tracked diff + all untracked entries appear and developer's later commit does NOT.
	for _, expected := range []string{
		"diff --git a/tracked.txt b/tracked.txt",
		"+line2-edited",
		"diff --git a/untracked_pkg/sub/hello.go b/untracked_pkg/sub/hello.go",
		"+func Hello() {}",
		"diff --git a/dir with space/no newline.txt b/dir with space/no newline.txt",
		"+beta\n\\ No newline at end of file",
		"diff --git a/untracked_pkg/sub/empty.txt b/untracked_pkg/sub/empty.txt",
		"Binary files /dev/null and b/untracked_pkg/sub/blob.bin differ",
		"new file mode 120000",
		"+/nonexistent/target",
	} {
		if !strings.Contains(diffOut, expected) {
			t.Fatalf("Diff missing %q\n--- got ---\n%s", expected, diffOut)
		}
	}
	if strings.Contains(diffOut, "later.txt") {
		t.Fatalf("Diff leaked developer's later commit:\n%s", diffOut)
	}

	for _, expected := range []string{
		"tracked.txt",
		"untracked_pkg/sub/hello.go",
		"dir with space/no newline.txt",
		"untracked_pkg/sub/empty.txt",
		"untracked_pkg/sub/blob.bin",
		"untracked_pkg/sub/dangling.lnk",
	} {
		if !strings.Contains(statOut, expected) {
			t.Fatalf("DiffStat missing %q\n--- got ---\n%s", expected, statOut)
		}
	}
	if strings.Contains(statOut, "later.txt") {
		t.Fatalf("DiffStat leaked developer's later commit:\n%s", statOut)
	}

	// Verify empty untracked-only diff still works when tracked diff is empty.
	if err := os.WriteFile(filepath.Join(info.Path, "tracked.txt"), []byte("line1\nline2\n"), 0o600); err != nil {
		t.Fatalf("restore tracked.txt: %v", err)
	}
	untrackedOnlyDiff, err := mgr.Diff(context.Background(), info.Path, baseSHA)
	if err != nil {
		t.Fatalf("Diff untracked-only: %v", err)
	}
	if !strings.Contains(untrackedOnlyDiff, "untracked_pkg/sub/hello.go") {
		t.Fatalf("expected untracked file in untracked-only Diff, got %q", untrackedOnlyDiff)
	}
	untrackedOnlyStat, err := mgr.DiffStat(context.Background(), info.Path, baseSHA)
	if err != nil {
		t.Fatalf("DiffStat untracked-only: %v", err)
	}
	if !strings.Contains(untrackedOnlyStat, "untracked file(s)") {
		t.Fatalf("expected untracked summary in DiffStat, got %q", untrackedOnlyStat)
	}
}

func TestRemoveWorktreeCleansDirectoryAndMetadata(t *testing.T) {
	repoDir, _ := initTestRepo(t)
	wsRoot := t.TempDir()

	mgr, err := NewManager(wsRoot, DefaultTimeout)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	runID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	info, err := mgr.CreateWorktree(context.Background(), repoDir, runID, "HEAD")
	if err != nil {
		t.Fatalf("CreateWorktree: %v", err)
	}

	// Dirty the worktree with untracked data to ensure --force removes it cleanly.
	if err := os.WriteFile(filepath.Join(info.Path, "dirty.txt"), []byte("dirty\n"), 0o600); err != nil {
		t.Fatalf("write dirty.txt: %v", err)
	}

	if err := mgr.RemoveWorktree(context.Background(), repoDir, info.Path); err != nil {
		t.Fatalf("RemoveWorktree: %v", err)
	}
	if _, statErr := os.Stat(info.Path); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected worktree dir removed, stat err = %v", statErr)
	}
	wtList := runTestGit(t, repoDir, "worktree", "list", "--porcelain")
	if strings.Contains(wtList, info.Path) || strings.Contains(wtList, runID.String()) {
		t.Fatalf("git worktree list still references removed worktree:\n%s", wtList)
	}

	// Second call when directory is already missing should prune cleanly without error.
	if err := mgr.RemoveWorktree(context.Background(), repoDir, info.Path); err != nil {
		t.Fatalf("idempotent RemoveWorktree: %v", err)
	}
}

func TestValidationAndCancelledContext(t *testing.T) {
	repoDir, baseSHA := initTestRepo(t)
	wsRoot := t.TempDir()

	mgr, err := NewManager(wsRoot, DefaultTimeout)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	runID, err := identity.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}

	if _, err := mgr.Diff(context.Background(), "", baseSHA); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for empty worktreePath, got %v", err)
	}
	if _, err := mgr.Diff(context.Background(), repoDir, ""); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for empty baseSHA, got %v", err)
	}
	if _, err := mgr.DiffStat(context.Background(), repoDir, "--option"); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for flag-like baseSHA, got %v", err)
	}
	if _, err := mgr.CreateWorktree(context.Background(), repoDir, identity.BinaryUUID{}, "HEAD"); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for zero runID, got %v", err)
	}
	if _, err := mgr.CreateWorktree(context.Background(), "relative/path", runID, "HEAD"); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for relative repoPath, got %v", err)
	}
	if _, err := mgr.CreateWorktree(context.Background(), repoDir, runID, "--bad-ref"); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for flag-like baseRef, got %v", err)
	}
	if err := mgr.RemoveWorktree(context.Background(), repoDir, repoDir); !errors.Is(err, ports.ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput when worktreePath == repoPath, got %v", err)
	}

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := mgr.CreateWorktree(cancelledCtx, repoDir, runID, "HEAD"); err == nil {
		t.Fatalf("expected error on cancelled context")
	}
}

func TestParsePorcelainV2UntrackedSkipsRenameOrigPath(t *testing.T) {
	raw := []byte(
		"1 .M N... 100644 100644 100644 abc abc tracked.txt\x00" +
			"2 R. N... 100644 100644 100644 abc abc R100 new.txt\x00old.txt\x00" +
			"? b/untracked.txt\x00" +
			"? a/first.txt\x00",
	)
	got := parsePorcelainV2Untracked(raw)
	want := []string{"a/first.txt", "b/untracked.txt"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("parsePorcelainV2Untracked = %v, want %v", got, want)
	}
}
