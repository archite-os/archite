package cli

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/archite-os/archite/server/internal/ports"
)

const DefaultVerifyTimeout = 5 * time.Second

type EnvLookupFunc func(string) (string, bool)

type Config struct {
	AdaptersDir   string
	EnvLookup     EnvLookupFunc
	VerifyTimeout time.Duration
}

func DefaultConfig() Config {
	return Config{
		EnvLookup:     os.LookupEnv,
		VerifyTimeout: DefaultVerifyTimeout,
	}
}

type adapterRevision struct {
	id           string
	cliBinary    string
	versionRegex *regexp.Regexp
	argvTemplate []string
	envAllowlist []string
	streamParser StreamParserConfig
	sourcePath   string

	verifyOnce sync.Once
	verifyErr  error
}

type registrySnapshot struct {
	adapters map[string]*adapterRevision
}

type Registry struct {
	cfg      Config
	logger   *slog.Logger
	snapshot atomic.Pointer[registrySnapshot]
}

var _ ports.CLIAdapterRegistry = (*Registry)(nil)

func NewRegistry(cfg Config, logger *slog.Logger) (*Registry, error) {
	if cfg.VerifyTimeout <= 0 {
		return nil, fmt.Errorf("verify timeout must be > 0, got %s: %w", cfg.VerifyTimeout, ports.ErrInvalidInput)
	}
	if cfg.EnvLookup == nil {
		cfg.EnvLookup = os.LookupEnv
	}
	if logger == nil {
		logger = slog.Default()
	}

	reg := &Registry{
		cfg:    cfg,
		logger: logger,
	}
	if err := reg.Reload(); err != nil {
		return nil, err
	}
	return reg, nil
}

func (r *Registry) Reload() error {
	dir := strings.TrimSpace(r.cfg.AdaptersDir)
	if dir == "" {
		r.logger.Warn("adapters_dir is empty; booting with empty CLI adapter registry")
		r.snapshot.Store(&registrySnapshot{adapters: make(map[string]*adapterRevision)})
		return nil
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read adapters_dir %q: %w", dir, err)
	}

	loaded := make(map[string]*adapterRevision)
	for _, entry := range entries {
		manifestPath, ok, err := resolveManifestPath(dir, entry)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}

		raw, err := os.ReadFile(manifestPath) //nolint:gosec // G304: manifestPath resolves inside configured adapters_dir
		if err != nil {
			return fmt.Errorf("read adapter manifest %q: %w", manifestPath, err)
		}
		parsed, err := parseAdapterYAML(raw)
		if err != nil {
			return fmt.Errorf("load adapter %q: %w", manifestPath, err)
		}

		if prev, dup := loaded[parsed.config.ID]; dup {
			return fmt.Errorf("duplicate adapter id %q in %q (already loaded from %q): %w", parsed.config.ID, manifestPath, prev.sourcePath, ports.ErrInvalidInput)
		}

		loaded[parsed.config.ID] = &adapterRevision{
			id:           parsed.config.ID,
			cliBinary:    parsed.config.CLIBinary,
			versionRegex: parsed.versionRegex,
			argvTemplate: parsed.config.ArgvTemplate,
			envAllowlist: parsed.config.EnvAllowlist,
			streamParser: parsed.config.StreamParser,
			sourcePath:   manifestPath,
		}
	}

	r.snapshot.Store(&registrySnapshot{adapters: loaded})
	return nil
}

func resolveManifestPath(dir string, entry os.DirEntry) (string, bool, error) {
	fullPath := filepath.Join(dir, entry.Name())
	info, err := os.Stat(fullPath)
	if err != nil {
		return "", false, fmt.Errorf("stat adapter entry %q: %w", fullPath, err)
	}
	if info.IsDir() {
		candidate := filepath.Join(fullPath, "adapter.yaml")
		fi, err := os.Stat(candidate)
		if err != nil {
			if os.IsNotExist(err) {
				return "", false, nil
			}
			return "", false, fmt.Errorf("stat adapter manifest %q: %w", candidate, err)
		}
		if fi.IsDir() {
			return "", false, fmt.Errorf("adapter manifest %q is a directory: %w", candidate, ports.ErrInvalidInput)
		}
		return candidate, true, nil
	}
	if strings.HasSuffix(entry.Name(), ".yaml") || strings.HasSuffix(entry.Name(), ".yml") {
		return fullPath, true, nil
	}
	return "", false, nil
}

func (r *Registry) Compile(ctx context.Context, adapterID string, req ports.AdapterExecRequest) (ports.CompiledCommand, error) {
	if ctx == nil {
		return ports.CompiledCommand{}, fmt.Errorf("compile context must not be nil: %w", ports.ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return ports.CompiledCommand{}, err
	}
	if strings.TrimSpace(adapterID) == "" {
		return ports.CompiledCommand{}, fmt.Errorf("adapter_id is required: %w", ports.ErrInvalidInput)
	}

	// Pin snapshot once on entry so concurrent Reload never mixes revisions mid-compile.
	snap := r.snapshot.Load()
	var rev *adapterRevision
	if snap != nil {
		rev = snap.adapters[adapterID]
	}
	if rev == nil {
		return ports.CompiledCommand{}, fmt.Errorf("adapter %q not found: %w", adapterID, ports.ErrNotFound)
	}

	// Single-pass replacer prevents prompt containing "{{worktree}}" from double-expanding.
	replacer := strings.NewReplacer(
		"{{prompt}}", req.Prompt,
		"{{worktree}}", req.WorktreePath,
	)

	argv := make([]string, 0, 1+len(rev.argvTemplate))
	argv = append(argv, rev.cliBinary)
	for _, tmpl := range rev.argvTemplate {
		argv = append(argv, replacer.Replace(tmpl))
	}

	return ports.CompiledCommand{
		Argv:    argv,
		Env:     r.buildAllowlistedEnv(rev.envAllowlist),
		Workdir: req.WorktreePath,
	}, nil
}

func (r *Registry) VerifyBinary(ctx context.Context, adapterID string) error {
	if ctx == nil {
		return fmt.Errorf("verify context must not be nil: %w", ports.ErrInvalidInput)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(adapterID) == "" {
		return fmt.Errorf("adapter_id is required: %w", ports.ErrInvalidInput)
	}

	// Pin snapshot once on entry so concurrent Reload never swaps revision under verifyOnce.
	snap := r.snapshot.Load()
	var rev *adapterRevision
	if snap != nil {
		rev = snap.adapters[adapterID]
	}
	if rev == nil {
		return fmt.Errorf("adapter %q not found: %w", adapterID, ports.ErrNotFound)
	}

	rev.verifyOnce.Do(func() {
		// Isolate from caller ctx so one cancelled run never poisons shared revision cache.
		verifyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.cfg.VerifyTimeout)
		defer cancel()

		cmd := exec.CommandContext(verifyCtx, rev.cliBinary, "--version") //nolint:gosec // G204: cliBinary comes from validated adapter manifest
		cmd.Env = r.buildAllowlistedEnv(rev.envAllowlist)
		// Bound pipe drain if a grandchild holds stdout/stderr open after ctx cancellation.
		cmd.WaitDelay = 100 * time.Millisecond

		out, err := cmd.CombinedOutput()
		trimmed := strings.TrimSpace(string(out))
		if err != nil {
			rev.verifyErr = fmt.Errorf("verify adapter %q binary %q --version: %w (output: %q)", rev.id, rev.cliBinary, err, trimmed)
			return
		}
		if !rev.versionRegex.MatchString(trimmed) {
			rev.verifyErr = fmt.Errorf("verify adapter %q binary %q --version output %q did not match %q", rev.id, rev.cliBinary, trimmed, rev.versionRegex.String())
			return
		}
	})

	if err := ctx.Err(); err != nil {
		return err
	}
	return rev.verifyErr
}

func (r *Registry) buildAllowlistedEnv(allowlist []string) []string {
	// Non-nil slice mandatory: nil cmd.Env inherits os.Environ() wholesale in os/exec.
	env := make([]string, 0, len(allowlist))
	for _, key := range allowlist {
		if val, ok := r.cfg.EnvLookup(key); ok {
			env = append(env, key+"="+val)
		}
	}
	return env
}
