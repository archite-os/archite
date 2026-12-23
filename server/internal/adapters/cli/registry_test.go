package cli_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/archite-os/archite/server/internal/adapters/cli"
	"github.com/archite-os/archite/server/internal/ports"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func writeTestAdapter(t *testing.T, dir, sub, body string) string {
	t.Helper()
	p := filepath.Join(dir, sub, "adapter.yaml")
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	return p
}

func writeFakeScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(body), 0o700); err != nil {
		t.Fatalf("WriteFile script: %v", err)
	}
	return p
}

func TestInvariant_EmptyAdaptersDir_BootOK(t *testing.T) {
	t.Parallel()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	cfg := cli.DefaultConfig()
	cfg.AdaptersDir = ""

	reg, err := cli.NewRegistry(cfg, logger)
	if err != nil {
		t.Fatalf("NewRegistry with empty adapters_dir failed: %v", err)
	}
	if reg == nil {
		t.Fatal("NewRegistry returned nil registry")
	}

	logOut := logBuf.String()
	if !strings.Contains(logOut, "WARN") || !strings.Contains(logOut, "adapters_dir") {
		t.Fatalf("expected warning log about empty adapters_dir, got: %q", logOut)
	}

	ctx := context.Background()
	if _, err := reg.Compile(ctx, "claude-code-cli", ports.AdapterExecRequest{
		Prompt:       "hi",
		WorktreePath: t.TempDir(),
	}); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("Compile on empty registry err = %v, want ports.ErrNotFound", err)
	}

	if err := reg.VerifyBinary(ctx, "claude-code-cli"); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("VerifyBinary on empty registry err = %v, want ports.ErrNotFound", err)
	}
}

func TestInvariant_InvalidAdapterYAML_ActionableError(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		yamlBody    string
		wantContain string
	}{
		{
			name: "yaml_anchor_and_alias",
			yamlBody: `
id: bad-alias
cli_binary: echo
version_regex: '\d+'
argv_template:
  - &a "-p"
  - *a
`,
			wantContain: "anchor",
		},
		{
			name: "yaml_alias_only",
			yamlBody: `
id: bad-alias-only
cli_binary: echo
version_regex: '\d+'
argv_template:
  - *missing
`,
			wantContain: "alias",
		},
		{
			name: "yaml_merge_key",
			yamlBody: `
defaults:
  event_format: jsonl
id: bad-merge
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
stream_parser:
  <<:
    event_format: jsonl
`,
			wantContain: "merge",
		},
		{
			name: "yaml_literal_merge_key",
			yamlBody: `
id: bad-literal-merge
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
"<<": "nope"
`,
			wantContain: "merge",
		},
		{
			name: "duplicate_key_top_level",
			yamlBody: `
id: dup-1
id: dup-2
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
`,
			wantContain: "duplicate",
		},
		{
			name: "duplicate_key_nested",
			yamlBody: `
id: dup-nested
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
stream_parser:
  event_format: jsonl
  event_format: jsonl
`,
			wantContain: "duplicate",
		},
		{
			name: "unknown_field_top_level",
			yamlBody: `
id: unknown-field
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
unexpected_key: true
`,
			wantContain: "unexpected_key",
		},
		{
			name: "unknown_field_nested",
			yamlBody: `
id: unknown-nested
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
stream_parser:
  event_format: jsonl
  bogus: 1
`,
			wantContain: "bogus",
		},
		{
			name: "multiple_yaml_documents",
			yamlBody: `---
id: doc-1
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
---
id: doc-2
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
`,
			wantContain: "multiple",
		},
		{
			name: "unknown_placeholder",
			yamlBody: `
id: bad-placeholder
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{foo}}"]
`,
			wantContain: "{{foo}}",
		},
		{
			name: "placeholder_whitespace_rejected",
			yamlBody: `
id: bad-placeholder-space
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{ prompt }}"]
`,
			wantContain: "unknown placeholder",
		},
		{
			name: "unclosed_placeholder",
			yamlBody: `
id: unclosed
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt"]
`,
			wantContain: "unclosed",
		},
		{
			name: "unmatched_closing_braces",
			yamlBody: `
id: unmatched-close
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}}}"]
`,
			wantContain: "unmatched",
		},
		{
			name: "text_template_trim_open",
			yamlBody: `
id: trim-open
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{- .Prompt -}}"]
`,
			wantContain: "text/template",
		},
		{
			name: "text_template_trim_close",
			yamlBody: `
id: trim-close
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt -}}"]
`,
			wantContain: "text/template",
		},
		{
			name: "text_template_if",
			yamlBody: `
id: tmpl-if
cli_binary: echo
version_regex: '\d+'
argv_template: ["{{if .Prompt}}ok{{end}}"]
`,
			wantContain: "text/template",
		},
		{
			name: "text_template_range",
			yamlBody: `
id: tmpl-range
cli_binary: echo
version_regex: '\d+'
argv_template: ["{{range .Args}}x{{end}}"]
`,
			wantContain: "text/template",
		},
		{
			name: "text_template_with",
			yamlBody: `
id: tmpl-with
cli_binary: echo
version_regex: '\d+'
argv_template: ["{{with .Worktree}}x{{end}}"]
`,
			wantContain: "text/template",
		},
		{
			name: "text_template_define",
			yamlBody: `
id: tmpl-define
cli_binary: echo
version_regex: '\d+'
argv_template: ['{{define "x"}}y{{end}}']
`,
			wantContain: "text/template",
		},
		{
			name: "text_template_template",
			yamlBody: `
id: tmpl-template
cli_binary: echo
version_regex: '\d+'
argv_template: ['{{template "x"}}']
`,
			wantContain: "text/template",
		},
		{
			name: "text_template_dot_field",
			yamlBody: `
id: tmpl-dot
cli_binary: echo
version_regex: '\d+'
argv_template: ["{{.Prompt}}"]
`,
			wantContain: "text/template",
		},
		{
			name: "invalid_version_regex",
			yamlBody: `
id: bad-regex
cli_binary: echo
version_regex: '[unclosed'
argv_template: ["-p", "{{prompt}}"]
`,
			wantContain: "version_regex",
		},
		{
			name: "missing_id",
			yamlBody: `
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
`,
			wantContain: "id",
		},
		{
			name: "missing_cli_binary",
			yamlBody: `
id: no-bin
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
`,
			wantContain: "cli_binary",
		},
		{
			name: "empty_argv_template",
			yamlBody: `
id: empty-argv
cli_binary: echo
version_regex: '\d+'
argv_template: []
`,
			wantContain: "argv_template",
		},
		{
			name: "unsupported_event_format",
			yamlBody: `
id: bad-format
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
stream_parser:
  event_format: xml
`,
			wantContain: "event_format",
		},
		{
			name: "invalid_env_allowlist_equals",
			yamlBody: `
id: bad-env
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
env_allowlist:
  - FOO=bar
`,
			wantContain: "env_allowlist",
		},
		{
			name:        "empty_yaml",
			yamlBody:    "   \n# comment only\n",
			wantContain: "empty",
		},
		{
			name:        "non_mapping_root",
			yamlBody:    "- item1\n- item2\n",
			wantContain: "mapping",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			writeTestAdapter(t, dir, tc.name, tc.yamlBody)

			cfg := cli.DefaultConfig()
			cfg.AdaptersDir = dir

			_, err := cli.NewRegistry(cfg, slog.New(slog.DiscardHandler))
			if err == nil {
				t.Fatalf("expected error for invalid adapter YAML (%s), got nil", tc.name)
			}
			if !errors.Is(err, ports.ErrInvalidInput) {
				t.Fatalf("err = %v, want errors.Is(_, ports.ErrInvalidInput)", err)
			}
			if !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.wantContain)) {
				t.Fatalf("err = %q, want substring %q", err.Error(), tc.wantContain)
			}
		})
	}
}

func TestClaudeCodeCLI_CompileAndEnvIsolation(t *testing.T) {
	t.Setenv("AMBIENT_SECRET_TOKEN", "should-never-leak")
	t.Setenv("ANTHROPIC_API_KEY", "test-api-key")

	adaptersDir := filepath.Join("..", "..", "..", "..", "adapters")
	cfg := cli.DefaultConfig()
	cfg.AdaptersDir = adaptersDir

	reg, err := cli.NewRegistry(cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewRegistry(%q): %v", adaptersDir, err)
	}

	worktree := t.TempDir()
	// Prompt deliberately contains {{worktree}} to verify single-pass non-recursive substitution.
	prompt := "fix bug referencing literal {{worktree}} placeholder"
	cmd, err := reg.Compile(context.Background(), "claude-code-cli", ports.AdapterExecRequest{
		Prompt:       prompt,
		WorktreePath: worktree,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	wantArgv := []string{"claude", "-p", prompt, "--output-format", "stream-json", "--verbose"}
	if !slices.Equal(cmd.Argv, wantArgv) {
		t.Fatalf("Argv = %#v, want %#v", cmd.Argv, wantArgv)
	}
	if cmd.Workdir != worktree {
		t.Fatalf("Workdir = %q, want %q", cmd.Workdir, worktree)
	}

	if !slices.Contains(cmd.Env, "ANTHROPIC_API_KEY=test-api-key") {
		t.Fatalf("Env %#v missing allowlisted ANTHROPIC_API_KEY", cmd.Env)
	}
	hasPath := false
	for _, kv := range cmd.Env {
		if strings.HasPrefix(kv, "PATH=") {
			hasPath = true
		}
		if strings.HasPrefix(kv, "AMBIENT_SECRET_TOKEN=") {
			t.Fatalf("Env leaked ambient secret: %q", kv)
		}
	}
	if !hasPath {
		t.Fatalf("Env %#v missing allowlisted PATH", cmd.Env)
	}
}

func TestCompile_EmptyAllowlistAndWorktreePlaceholder(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeTestAdapter(t, dir, "custom", `
id: custom-cli
cli_binary: /usr/local/bin/custom
version_regex: '^1\.0\.0$'
argv_template:
  - "--dir"
  - "{{worktree}}"
  - "--prompt={{prompt}}"
env_allowlist: []
`)

	cfg := cli.DefaultConfig()
	cfg.AdaptersDir = dir
	cfg.EnvLookup = func(k string) (string, bool) {
		if k == "AMBIENT_SECRET" {
			return "leak", true
		}
		return "", false
	}

	reg, err := cli.NewRegistry(cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}

	cmd, err := reg.Compile(context.Background(), "custom-cli", ports.AdapterExecRequest{
		Prompt:       "run tests",
		WorktreePath: "/tmp/wt-123",
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	wantArgv := []string{"/usr/local/bin/custom", "--dir", "/tmp/wt-123", "--prompt=run tests"}
	if !slices.Equal(cmd.Argv, wantArgv) {
		t.Fatalf("Argv = %#v, want %#v", cmd.Argv, wantArgv)
	}
	if cmd.Env == nil || len(cmd.Env) != 0 {
		t.Fatalf("Env = %#v (nil=%v), want non-nil empty slice", cmd.Env, cmd.Env == nil)
	}
}

func TestVerifyBinary_LazyCachingAndFailures(t *testing.T) {
	t.Parallel()

	t.Run("lazy_and_cached_success", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		binDir := t.TempDir()
		counterFile := filepath.Join(dir, "invocations.txt")
		script := writeFakeScript(t, binDir, "fake-cli", fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
if [ -n "${AMBIENT_SECRET:-}" ]; then
  echo "LEAKED_SECRET" >&2
  exit 99
fi
echo "called" >> %q
if [ "${1:-}" = "--version" ]; then
  echo "2.1.4 (Fake CLI)"
  exit 0
fi
exit 1
`, counterFile))

		writeTestAdapter(t, dir, "fake", fmt.Sprintf(`
id: fake-cli
cli_binary: %q
version_regex: '\d+\.\d+\.\d+'
argv_template: ["-p", "{{prompt}}"]
env_allowlist:
  - PATH
`, script))

		cfg := cli.DefaultConfig()
		cfg.AdaptersDir = dir
		cfg.EnvLookup = func(key string) (string, bool) {
			if key == "PATH" {
				return os.LookupEnv("PATH")
			}
			if key == "AMBIENT_SECRET" {
				return "must-not-pass", true
			}
			return "", false
		}

		reg, err := cli.NewRegistry(cfg, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatalf("NewRegistry: %v", err)
		}

		// VerifyBinary must be lazy on load.
		if _, err := os.Stat(counterFile); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected binary not invoked on NewRegistry, stat err = %v", err)
		}

		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs <- reg.VerifyBinary(context.Background(), "fake-cli")
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("VerifyBinary concurrent call failed: %v", err)
			}
		}

		raw, err := os.ReadFile(counterFile)
		if err != nil {
			t.Fatalf("ReadFile counter: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
		if len(lines) != 1 {
			t.Fatalf("expected exactly 1 binary invocation across 8 VerifyBinary calls, got %d (%q)", len(lines), string(raw))
		}
	})

	t.Run("regex_mismatch_cached", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		binDir := t.TempDir()
		counterFile := filepath.Join(dir, "invocations.txt")
		script := writeFakeScript(t, binDir, "bad-ver", fmt.Sprintf(`#!/usr/bin/env bash
echo "called" >> %q
echo "dev-build"
`, counterFile))

		writeTestAdapter(t, dir, "bad-ver", fmt.Sprintf(`
id: bad-ver
cli_binary: %q
version_regex: '^v\d+\.\d+\.\d+$'
argv_template: ["-p", "{{prompt}}"]
env_allowlist:
  - PATH
`, script))

		cfg := cli.DefaultConfig()
		cfg.AdaptersDir = dir
		reg, err := cli.NewRegistry(cfg, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatalf("NewRegistry: %v", err)
		}

		err1 := reg.VerifyBinary(context.Background(), "bad-ver")
		err2 := reg.VerifyBinary(context.Background(), "bad-ver")
		if err1 == nil || err2 == nil {
			t.Fatalf("expected version mismatch error, got err1=%v err2=%v", err1, err2)
		}
		if !strings.Contains(err1.Error(), "did not match") {
			t.Fatalf("expected actionable mismatch message, got: %v", err1)
		}

		raw, err := os.ReadFile(counterFile)
		if err != nil {
			t.Fatalf("ReadFile counter: %v", err)
		}
		if lines := strings.Split(strings.TrimSpace(string(raw)), "\n"); len(lines) != 1 {
			t.Fatalf("expected failure cached after 1 run, got %d runs", len(lines))
		}
	})

	t.Run("timeout_enforced", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		binDir := t.TempDir()
		script := writeFakeScript(t, binDir, "slow-cli", `#!/usr/bin/env bash
sleep 5
echo "1.0.0"
`)

		writeTestAdapter(t, dir, "slow", fmt.Sprintf(`
id: slow-cli
cli_binary: %q
version_regex: '\d+\.\d+\.\d+'
argv_template: ["-p", "{{prompt}}"]
env_allowlist:
  - PATH
`, script))

		cfg := cli.DefaultConfig()
		cfg.AdaptersDir = dir
		cfg.VerifyTimeout = 80 * time.Millisecond

		reg, err := cli.NewRegistry(cfg, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatalf("NewRegistry: %v", err)
		}

		start := time.Now()
		err = reg.VerifyBinary(context.Background(), "slow-cli")
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("expected timeout error from slow --version")
		}
		if elapsed > 2*time.Second {
			t.Fatalf("VerifyBinary took %s, expected prompt timeout near 80ms", elapsed)
		}
	})
}

func TestVerifyBinary_CallerCancelDoesNotPoisonCache(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	binDir := t.TempDir()
	startedMarker := filepath.Join(dir, "started")
	releaseMarker := filepath.Join(dir, "release")
	counterFile := filepath.Join(dir, "invocations.txt")

	script := writeFakeScript(t, binDir, "cancellable-cli", fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
echo "called" >> %q
touch %q
while [ ! -f %q ]; do
  sleep 0.01
done
echo "1.2.3"
`, counterFile, startedMarker, releaseMarker))

	writeTestAdapter(t, dir, "cancellable", fmt.Sprintf(`
id: cancellable-cli
cli_binary: %q
version_regex: '^1\.2\.3$'
argv_template: ["-p", "{{prompt}}"]
env_allowlist:
  - PATH
`, script))

	cfg := cli.DefaultConfig()
	cfg.AdaptersDir = dir

	reg, err := cli.NewRegistry(cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	call1Done := make(chan error, 1)
	go func() {
		call1Done <- reg.VerifyBinary(ctx1, "cancellable-cli")
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(startedMarker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			cancel1()
			t.Fatal("timed out waiting for --version script to start")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Cancel caller 1 while --version is still executing, then allow script to finish cleanly.
	cancel1()
	if err := os.WriteFile(releaseMarker, []byte("go"), 0o600); err != nil {
		t.Fatalf("write releaseMarker: %v", err)
	}

	if err := <-call1Done; !errors.Is(err, context.Canceled) {
		t.Fatalf("first cancelled VerifyBinary err = %v, want context.Canceled", err)
	}

	// Subsequent caller with fresh context must succeed from unpoisoned revision cache.
	if err := reg.VerifyBinary(context.Background(), "cancellable-cli"); err != nil {
		t.Fatalf("second VerifyBinary failed (cache poisoned by caller1 cancel): %v", err)
	}

	raw, err := os.ReadFile(counterFile)
	if err != nil {
		t.Fatalf("ReadFile counter: %v", err)
	}
	if lines := strings.Split(strings.TrimSpace(string(raw)), "\n"); len(lines) != 1 {
		t.Fatalf("expected 1 binary invocation, got %d (%q)", len(lines), string(raw))
	}
}

func TestRegistry_ConcurrentReloadPinsInFlightRevision(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	binDir := t.TempDir()

	startedMarker := filepath.Join(dir, "v1.started")
	releaseMarker := filepath.Join(dir, "v1.release")

	v1Script := writeFakeScript(t, binDir, "cli-v1", fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
touch %q
while [ ! -f %q ]; do
  sleep 0.01
done
echo "1.0.0"
`, startedMarker, releaseMarker))

	v2Script := writeFakeScript(t, binDir, "cli-v2", `#!/usr/bin/env bash
echo "2.0.0"
`)

	v1YAML := fmt.Sprintf(`
id: swapper
cli_binary: %q
version_regex: '^1\.0\.0$'
argv_template: ["--rev1", "{{prompt}}", "{{worktree}}"]
env_allowlist:
  - PATH
  - REV1_VAR
`, v1Script)

	v2YAML := fmt.Sprintf(`
id: swapper
cli_binary: %q
version_regex: '^2\.0\.0$'
argv_template: ["--rev2", "{{prompt}}", "{{worktree}}"]
env_allowlist:
  - PATH
  - REV2_VAR
`, v2Script)

	writeTestAdapter(t, dir, "swapper", v1YAML)

	cfg := cli.DefaultConfig()
	cfg.AdaptersDir = dir
	cfg.EnvLookup = func(k string) (string, bool) {
		switch k {
		case "PATH":
			return os.LookupEnv("PATH")
		case "REV1_VAR":
			return "one", true
		case "REV2_VAR":
			return "two", true
		default:
			return "", false
		}
	}

	reg, err := cli.NewRegistry(cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}

	// Start VerifyBinary on v1 and wait until v1 script is executing.
	v1Done := make(chan error, 1)
	go func() {
		v1Done <- reg.VerifyBinary(context.Background(), "swapper")
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(startedMarker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for v1 VerifyBinary script to start")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Swap disk manifest to v2 and reload while v1 VerifyBinary is still in-flight.
	writeTestAdapter(t, dir, "swapper", v2YAML)
	if err := reg.Reload(); err != nil {
		t.Fatalf("Reload to v2: %v", err)
	}

	// New VerifyBinary sees v2 immediately and succeeds with v2's ^2\.0\.0$ regex.
	if err := reg.VerifyBinary(context.Background(), "swapper"); err != nil {
		t.Fatalf("v2 VerifyBinary failed: %v", err)
	}

	// Release in-flight v1 script; it must stay pinned to v1's ^1\.0\.0$ regex and succeed.
	if err := os.WriteFile(releaseMarker, []byte("go"), 0o600); err != nil {
		t.Fatalf("write releaseMarker: %v", err)
	}
	if err := <-v1Done; err != nil {
		t.Fatalf("in-flight v1 VerifyBinary failed after reload: %v", err)
	}

	// Concurrent Compile + Reload stress verifying zero torn revisions.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, 32)

	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				cmd, err := reg.Compile(context.Background(), "swapper", ports.AdapterExecRequest{
					Prompt:       "p",
					WorktreePath: "/tmp/wt",
				})
				if err != nil {
					errs <- fmt.Errorf("Compile: %w", err)
					return
				}
				isV1 := slices.Equal(cmd.Argv, []string{v1Script, "--rev1", "p", "/tmp/wt"})
				isV2 := slices.Equal(cmd.Argv, []string{v2Script, "--rev2", "p", "/tmp/wt"})
				if !isV1 && !isV2 {
					errs <- fmt.Errorf("unexpected Argv: %#v", cmd.Argv)
					return
				}
				hasR1 := slices.Contains(cmd.Env, "REV1_VAR=one")
				hasR2 := slices.Contains(cmd.Env, "REV2_VAR=two")
				if (isV1 && (!hasR1 || hasR2)) || (isV2 && (!hasR2 || hasR1)) {
					errs <- fmt.Errorf("torn revision compiled: Argv=%#v Env=%#v", cmd.Argv, cmd.Env)
					return
				}
			}
		}()
	}

	for i := range 20 {
		if i%2 == 0 {
			writeTestAdapter(t, dir, "swapper", v1YAML)
		} else {
			writeTestAdapter(t, dir, "swapper", v2YAML)
		}
		if err := reg.Reload(); err != nil {
			t.Fatalf("Reload iteration %d: %v", i, err)
		}
	}

	close(stop)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestRegistry_FailClosedConfigAndReloadPreservesSnapshot(t *testing.T) {
	t.Parallel()

	t.Run("zero_verify_timeout_rejected", func(t *testing.T) {
		t.Parallel()
		_, err := cli.NewRegistry(cli.Config{VerifyTimeout: 0}, slog.New(slog.DiscardHandler))
		if !errors.Is(err, ports.ErrInvalidInput) {
			t.Fatalf("err = %v, want ports.ErrInvalidInput", err)
		}
	})

	t.Run("missing_adapters_dir_rejected", func(t *testing.T) {
		t.Parallel()
		cfg := cli.DefaultConfig()
		cfg.AdaptersDir = filepath.Join(t.TempDir(), "does-not-exist")
		if _, err := cli.NewRegistry(cfg, slog.New(slog.DiscardHandler)); err == nil {
			t.Fatal("expected error for missing adapters_dir")
		}
	})

	t.Run("duplicate_adapter_id_rejected", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		body := `
id: same-id
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
`
		writeTestAdapter(t, dir, "a", body)
		writeTestAdapter(t, dir, "b", body)

		cfg := cli.DefaultConfig()
		cfg.AdaptersDir = dir
		_, err := cli.NewRegistry(cfg, slog.New(slog.DiscardHandler))
		if !errors.Is(err, ports.ErrInvalidInput) || !strings.Contains(err.Error(), "duplicate adapter id") {
			t.Fatalf("err = %v, want duplicate adapter id ErrInvalidInput", err)
		}
	})

	t.Run("failed_reload_preserves_previous_snapshot", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		writeTestAdapter(t, dir, "good", `
id: good-cli
cli_binary: echo
version_regex: '\d+'
argv_template: ["-p", "{{prompt}}"]
`)

		cfg := cli.DefaultConfig()
		cfg.AdaptersDir = dir
		reg, err := cli.NewRegistry(cfg, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatalf("NewRegistry: %v", err)
		}

		writeTestAdapter(t, dir, "good", "id: broken\nunknown_field: 1\n")
		if err := reg.Reload(); err == nil {
			t.Fatal("expected Reload failure on invalid YAML")
		}

		cmd, err := reg.Compile(context.Background(), "good-cli", ports.AdapterExecRequest{
			Prompt:       "still works",
			WorktreePath: "/tmp/wt",
		})
		if err != nil {
			t.Fatalf("Compile after failed Reload should use previous snapshot, got err: %v", err)
		}
		if !slices.Equal(cmd.Argv, []string{"echo", "-p", "still works"}) {
			t.Fatalf("Argv = %#v", cmd.Argv)
		}
	})
}
