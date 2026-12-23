package gitws

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
)

const (
	DefaultTimeout = 30 * time.Second

	maxUntrackedFileBytes = 16 * 1024 * 1024
	binarySniffBytes      = 8000
	maxDiffStatGraphWidth = 40
)

var _ ports.WorktreeManager = (*Manager)(nil)

type Config struct {
	WorkspacesRoot string
	Timeout        time.Duration
}

func DefaultConfig(workspacesRoot string) Config {
	return Config{
		WorkspacesRoot: workspacesRoot,
		Timeout:        DefaultTimeout,
	}
}

type Manager struct {
	workspacesRoot string
	timeout        time.Duration
}

func NewManager(workspacesRoot string, timeout time.Duration) (*Manager, error) {
	trimmed := strings.TrimSpace(workspacesRoot)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) {
		return nil, fmt.Errorf("%w: workspacesRoot must not be empty", ports.ErrInvalidInput)
	}
	if timeout <= 0 {
		return nil, fmt.Errorf("%w: timeout must be > 0", ports.ErrInvalidInput)
	}
	absRoot, err := filepath.Abs(trimmed)
	if err != nil {
		return nil, fmt.Errorf("resolve workspacesRoot: %w", err)
	}
	return &Manager{
		workspacesRoot: filepath.Clean(absRoot),
		timeout:        timeout,
	}, nil
}

func New(cfg Config) (*Manager, error) {
	return NewManager(cfg.WorkspacesRoot, cfg.Timeout)
}

func (m *Manager) CreateWorktree(ctx context.Context, repoPath string, runID identity.BinaryUUID, baseRef string) (ports.WorktreeInfo, error) {
	if err := m.validateReady(ctx); err != nil {
		return ports.WorktreeInfo{}, err
	}
	cleanRepo, err := validateDirPath("repoPath", repoPath)
	if err != nil {
		return ports.WorktreeInfo{}, err
	}
	if err := runID.Validate(); err != nil {
		return ports.WorktreeInfo{}, fmt.Errorf("%w: invalid runID: %w", ports.ErrInvalidInput, err)
	}
	ref := strings.TrimSpace(baseRef)
	if ref == "" {
		ref = "HEAD"
	}
	if strings.HasPrefix(ref, "-") || strings.ContainsRune(ref, 0) {
		return ports.WorktreeInfo{}, fmt.Errorf("%w: invalid baseRef", ports.ErrInvalidInput)
	}

	opCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()

	commonDirOut, err := runGit(opCtx, cleanRepo, "rev-parse", "--git-common-dir")
	if err != nil {
		return ports.WorktreeInfo{}, fmt.Errorf("resolve git common dir: %w", err)
	}
	commonDir := strings.TrimSpace(string(commonDirOut))
	if commonDir == "" {
		return ports.WorktreeInfo{}, errors.New("resolve git common dir: empty output")
	}
	if !filepath.IsAbs(commonDir) {
		commonDir = filepath.Join(cleanRepo, commonDir)
	}
	absCommon, err := filepath.Abs(commonDir)
	if err != nil {
		return ports.WorktreeInfo{}, fmt.Errorf("abs git common dir: %w", err)
	}
	canonicalCommon, err := filepath.EvalSymlinks(absCommon)
	if err != nil {
		return ports.WorktreeInfo{}, fmt.Errorf("eval symlinks git common dir: %w", err)
	}
	repoID := computeRepoID(filepath.Clean(canonicalCommon))

	shaOut, err := runGit(opCtx, cleanRepo, "rev-parse", "--verify", ref+"^{commit}")
	if err != nil {
		return ports.WorktreeInfo{}, fmt.Errorf("resolve baseRef %q: %w", ref, err)
	}
	baseSHA := strings.TrimSpace(string(shaOut))
	if !isValidGitSHA(baseSHA) {
		return ports.WorktreeInfo{}, fmt.Errorf("resolve baseRef %q: invalid commit SHA %q", ref, baseSHA)
	}

	parentDir := filepath.Join(m.workspacesRoot, repoID)
	if err := os.MkdirAll(parentDir, 0o750); err != nil {
		return ports.WorktreeInfo{}, fmt.Errorf("create worktree parent dir: %w", err)
	}
	if realParent, err := filepath.EvalSymlinks(parentDir); err == nil {
		parentDir = realParent
	}
	worktreePath := filepath.Join(parentDir, runID.String())

	// Guard against misconfigured workspacesRoot inside repoPath.
	if realRepo, err := filepath.EvalSymlinks(cleanRepo); err == nil {
		if rel, relErr := filepath.Rel(realRepo, worktreePath); relErr == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return ports.WorktreeInfo{}, fmt.Errorf("%w: worktreePath %q must be outside repoPath %q", ports.ErrInvalidInput, worktreePath, cleanRepo)
		}
	}

	if _, err := runGit(opCtx, cleanRepo, "worktree", "add", "--detach", worktreePath, baseSHA); err != nil {
		return ports.WorktreeInfo{}, fmt.Errorf("git worktree add: %w", err)
	}

	return ports.WorktreeInfo{
		Path:    worktreePath,
		BaseSHA: baseSHA,
	}, nil
}

func (m *Manager) DiffStat(ctx context.Context, worktreePath, baseSHA string) (string, error) {
	if err := m.validateReady(ctx); err != nil {
		return "", err
	}
	cleanWT, cleanSHA, err := validateDiffArgs(worktreePath, baseSHA)
	if err != nil {
		return "", err
	}

	opCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()

	trackedOut, err := runGit(opCtx, cleanWT, "--no-optional-locks", "diff", "--no-ext-diff", "--no-color", "--stat", cleanSHA, "--")
	if err != nil {
		return "", fmt.Errorf("git diff --stat: %w", err)
	}

	untrackedPaths, err := listUntrackedFiles(opCtx, cleanWT)
	if err != nil {
		return "", err
	}

	untrackedStat, err := formatUntrackedDiffStat(cleanWT, untrackedPaths)
	if err != nil {
		return "", err
	}

	return combineDiffParts(string(trackedOut), untrackedStat), nil
}

func (m *Manager) Diff(ctx context.Context, worktreePath, baseSHA string) (string, error) {
	if err := m.validateReady(ctx); err != nil {
		return "", err
	}
	cleanWT, cleanSHA, err := validateDiffArgs(worktreePath, baseSHA)
	if err != nil {
		return "", err
	}

	opCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()

	trackedOut, err := runGit(opCtx, cleanWT, "--no-optional-locks", "diff", "--no-ext-diff", "--no-color", cleanSHA, "--")
	if err != nil {
		return "", fmt.Errorf("git diff: %w", err)
	}

	untrackedPaths, err := listUntrackedFiles(opCtx, cleanWT)
	if err != nil {
		return "", err
	}

	untrackedDiff, err := formatUntrackedDiff(cleanWT, untrackedPaths)
	if err != nil {
		return "", err
	}

	return combineDiffParts(string(trackedOut), untrackedDiff), nil
}

func (m *Manager) RemoveWorktree(ctx context.Context, repoPath, worktreePath string) error {
	if err := m.validateReady(ctx); err != nil {
		return err
	}
	cleanRepo, err := validateDirPath("repoPath", repoPath)
	if err != nil {
		return err
	}
	cleanWT, err := validateAbsPath("worktreePath", worktreePath)
	if err != nil {
		return err
	}
	if cleanWT == cleanRepo {
		return fmt.Errorf("%w: worktreePath must not equal repoPath", ports.ErrInvalidInput)
	}

	opCtx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()

	if _, statErr := os.Stat(cleanWT); statErr == nil {
		if _, err := runGit(opCtx, cleanRepo, "worktree", "remove", "--force", cleanWT); err != nil {
			return fmt.Errorf("git worktree remove: %w", err)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return fmt.Errorf("stat worktreePath: %w", statErr)
	}

	if _, err := runGit(opCtx, cleanRepo, "worktree", "prune"); err != nil {
		return fmt.Errorf("git worktree prune: %w", err)
	}
	return nil
}

func (m *Manager) validateReady(ctx context.Context) error {
	if m == nil || m.workspacesRoot == "" || m.timeout <= 0 {
		return errors.New("gitws manager not initialized")
	}
	if ctx == nil {
		return fmt.Errorf("%w: context must not be nil", ports.ErrInvalidInput)
	}
	return nil
}

func validateAbsPath(name, raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsRune(trimmed, 0) {
		return "", fmt.Errorf("%w: %s must not be empty", ports.ErrInvalidInput, name)
	}
	if !filepath.IsAbs(trimmed) {
		return "", fmt.Errorf("%w: %s must be absolute", ports.ErrInvalidInput, name)
	}
	clean := filepath.Clean(trimmed)
	if strings.HasPrefix(clean, "-") {
		return "", fmt.Errorf("%w: invalid %s", ports.ErrInvalidInput, name)
	}
	return clean, nil
}

func validateDirPath(name, raw string) (string, error) {
	clean, err := validateAbsPath(name, raw)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(clean)
	if err != nil {
		return "", fmt.Errorf("%w: %s: %w", ports.ErrInvalidInput, name, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: %s must be a directory", ports.ErrInvalidInput, name)
	}
	return clean, nil
}

func validateDiffArgs(worktreePath, baseSHA string) (string, string, error) {
	cleanWT, err := validateDirPath("worktreePath", worktreePath)
	if err != nil {
		return "", "", err
	}
	cleanSHA := strings.TrimSpace(baseSHA)
	if cleanSHA == "" {
		return "", "", fmt.Errorf("%w: baseSHA must not be empty", ports.ErrInvalidInput)
	}
	if !isValidGitSHA(cleanSHA) {
		return "", "", fmt.Errorf("%w: invalid baseSHA %q", ports.ErrInvalidInput, cleanSHA)
	}
	return cleanWT, cleanSHA, nil
}

func computeRepoID(canonicalCommonDir string) string {
	sum := sha256.Sum256([]byte(canonicalCommonDir))
	return hex.EncodeToString(sum[:8])
}

func isValidGitSHA(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isHex := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

func cleanGitEnv() []string {
	pathVal := os.Getenv("PATH")
	if pathVal == "" {
		pathVal = "/usr/local/bin:/usr/bin:/bin"
	}
	return []string{
		"PATH=" + pathVal,
		"GIT_TERMINAL_PROMPT=0",
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL=" + os.DevNull,
		"LC_ALL=C",
	}
}

func runGit(ctx context.Context, dir string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", args...) //nolint:gosec // Binary is fixed "git"; args validated by callers.
	cmd.Dir = dir
	cmd.Env = cleanGitEnv()

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		errText := strings.TrimSpace(stderr.String())
		if errText != "" {
			return nil, fmt.Errorf("%w: %s", err, errText)
		}
		return nil, err
	}
	return stdout.Bytes(), nil
}

func listUntrackedFiles(ctx context.Context, worktreePath string) ([]string, error) {
	out, err := runGit(ctx, worktreePath, "--no-optional-locks", "status", "--porcelain=v2", "-z", "-uall")
	if err != nil {
		return nil, fmt.Errorf("git status: %w", err)
	}
	return parsePorcelainV2Untracked(out), nil
}

// parsePorcelainV2Untracked parses NUL-delimited `git status --porcelain=v2 -z` output,
// skipping the extra NUL-terminated origPath field emitted for `2 ` rename/copy entries.
func parsePorcelainV2Untracked(raw []byte) []string {
	var untracked []string
	for len(raw) > 0 {
		idx := bytes.IndexByte(raw, 0)
		var rec string
		if idx < 0 {
			rec = string(raw)
			raw = nil
		} else {
			rec = string(raw[:idx])
			raw = raw[idx+1:]
		}
		if rec == "" {
			continue
		}
		switch {
		case strings.HasPrefix(rec, "2 "):
			if next := bytes.IndexByte(raw, 0); next >= 0 {
				raw = raw[next+1:]
			} else {
				raw = nil
			}
		case strings.HasPrefix(rec, "? "):
			rel := rec[2:]
			if rel != "" {
				untracked = append(untracked, rel)
			}
		}
	}
	slices.Sort(untracked)
	return untracked
}

type untrackedEntryKind uint8

const (
	untrackedSkip untrackedEntryKind = iota
	untrackedRegular
	untrackedSymlink
)

type untrackedEntry struct {
	relPath    string
	kind       untrackedEntryKind
	mode       os.FileMode
	size       int64
	content    []byte
	binary     bool
	tooLarge   bool
	linkTarget string
}

func inspectUntracked(root *os.Root, relSlash string) (untrackedEntry, error) {
	localPath := filepath.FromSlash(relSlash)
	if !filepath.IsLocal(localPath) {
		return untrackedEntry{kind: untrackedSkip}, nil
	}
	fi, err := root.Lstat(localPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return untrackedEntry{kind: untrackedSkip}, nil
		}
		return untrackedEntry{}, fmt.Errorf("lstat untracked %q: %w", relSlash, err)
	}

	mode := fi.Mode()
	if mode&os.ModeSymlink != 0 {
		target, err := root.Readlink(localPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return untrackedEntry{kind: untrackedSkip}, nil
			}
			return untrackedEntry{}, fmt.Errorf("readlink untracked %q: %w", relSlash, err)
		}
		return untrackedEntry{
			relPath:    relSlash,
			kind:       untrackedSymlink,
			mode:       mode,
			linkTarget: target,
		}, nil
	}

	// Only regular files are read; directories/FIFOs/sockets/devices are skipped safely.
	if !mode.IsRegular() {
		return untrackedEntry{kind: untrackedSkip}, nil
	}

	if fi.Size() > maxUntrackedFileBytes {
		return untrackedEntry{
			relPath:  relSlash,
			kind:     untrackedRegular,
			mode:     mode,
			size:     fi.Size(),
			binary:   true,
			tooLarge: true,
		}, nil
	}

	f, err := root.Open(localPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return untrackedEntry{kind: untrackedSkip}, nil
		}
		return untrackedEntry{}, fmt.Errorf("open untracked %q: %w", relSlash, err)
	}
	defer func() { _ = f.Close() }()

	data, err := io.ReadAll(io.LimitReader(f, maxUntrackedFileBytes+1))
	if err != nil {
		return untrackedEntry{}, fmt.Errorf("read untracked %q: %w", relSlash, err)
	}
	if len(data) > maxUntrackedFileBytes {
		return untrackedEntry{
			relPath:  relSlash,
			kind:     untrackedRegular,
			mode:     mode,
			size:     int64(len(data)),
			binary:   true,
			tooLarge: true,
		}, nil
	}

	return untrackedEntry{
		relPath: relSlash,
		kind:    untrackedRegular,
		mode:    mode,
		size:    int64(len(data)),
		content: data,
		binary:  isBinaryContent(data),
	}, nil
}

func isBinaryContent(data []byte) bool {
	sniff := data
	if len(sniff) > binarySniffBytes {
		sniff = sniff[:binarySniffBytes]
	}
	return bytes.IndexByte(sniff, 0) >= 0
}

func gitFileMode(mode os.FileMode) string {
	if mode&0o111 != 0 {
		return "100755"
	}
	return "100644"
}

func splitDiffLines(data []byte) (lines []string, trailingNewline bool) {
	if len(data) == 0 {
		return nil, false
	}
	trailingNewline = data[len(data)-1] == '\n'
	trimmed := data
	if trailingNewline {
		trimmed = data[:len(data)-1]
	}
	parts := strings.Split(string(trimmed), "\n")
	return parts, trailingNewline
}

func formatUntrackedDiff(worktreePath string, untrackedPaths []string) (string, error) {
	if len(untrackedPaths) == 0 {
		return "", nil
	}
	root, err := os.OpenRoot(worktreePath)
	if err != nil {
		return "", fmt.Errorf("open worktree root: %w", err)
	}
	defer func() { _ = root.Close() }()

	var out strings.Builder
	for _, rel := range untrackedPaths {
		entry, err := inspectUntracked(root, rel)
		if err != nil {
			return "", err
		}
		switch entry.kind {
		case untrackedSkip:
			continue
		case untrackedSymlink:
			fmt.Fprintf(&out, "diff --git a/%s b/%s\n", entry.relPath, entry.relPath)
			out.WriteString("new file mode 120000\n")
			out.WriteString("--- /dev/null\n")
			fmt.Fprintf(&out, "+++ b/%s\n", entry.relPath)
			out.WriteString("@@ -0,0 +1 @@\n")
			fmt.Fprintf(&out, "+%s\n", entry.linkTarget)
			out.WriteString("\\ No newline at end of file\n")
		case untrackedRegular:
			fmt.Fprintf(&out, "diff --git a/%s b/%s\n", entry.relPath, entry.relPath)
			fmt.Fprintf(&out, "new file mode %s\n", gitFileMode(entry.mode))
			if entry.binary {
				fmt.Fprintf(&out, "Binary files /dev/null and b/%s differ\n", entry.relPath)
				continue
			}
			if len(entry.content) == 0 {
				continue
			}
			lines, trailingNewline := splitDiffLines(entry.content)
			out.WriteString("--- /dev/null\n")
			fmt.Fprintf(&out, "+++ b/%s\n", entry.relPath)
			fmt.Fprintf(&out, "@@ -0,0 +1,%d @@\n", len(lines))
			for _, line := range lines {
				out.WriteByte('+')
				out.WriteString(line)
				out.WriteByte('\n')
			}
			if !trailingNewline {
				out.WriteString("\\ No newline at end of file\n")
			}
		}
	}
	return out.String(), nil
}

func formatUntrackedDiffStat(worktreePath string, untrackedPaths []string) (string, error) {
	if len(untrackedPaths) == 0 {
		return "", nil
	}
	root, err := os.OpenRoot(worktreePath)
	if err != nil {
		return "", fmt.Errorf("open worktree root: %w", err)
	}
	defer func() { _ = root.Close() }()

	var out strings.Builder
	var fileCount, totalInsertions int
	for _, rel := range untrackedPaths {
		entry, err := inspectUntracked(root, rel)
		if err != nil {
			return "", err
		}
		switch entry.kind {
		case untrackedSkip:
			continue
		case untrackedSymlink:
			fileCount++
			totalInsertions++
			fmt.Fprintf(&out, " %s | 1 + (untracked symlink)\n", entry.relPath)
		case untrackedRegular:
			fileCount++
			if entry.binary {
				fmt.Fprintf(&out, " %s | Bin 0 -> %d bytes (untracked)\n", entry.relPath, entry.size)
				continue
			}
			lines, _ := splitDiffLines(entry.content)
			n := len(lines)
			totalInsertions += n
			if n == 0 {
				fmt.Fprintf(&out, " %s | 0 (untracked)\n", entry.relPath)
				continue
			}
			plusCount := min(n, maxDiffStatGraphWidth)
			fmt.Fprintf(&out, " %s | %d %s (untracked)\n", entry.relPath, n, strings.Repeat("+", plusCount))
		}
	}
	if fileCount == 0 {
		return "", nil
	}
	fmt.Fprintf(&out, " %d untracked file(s), %d insertion(s)(+)\n", fileCount, totalInsertions)
	return out.String(), nil
}

func combineDiffParts(tracked, untracked string) string {
	if tracked == "" {
		return untracked
	}
	if untracked == "" {
		return tracked
	}
	if !strings.HasSuffix(tracked, "\n") {
		return tracked + "\n" + untracked
	}
	return tracked + untracked
}
